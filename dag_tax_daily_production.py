"""
DAG: Tax Integration — Daily Production
=========================================
Pipeline harian untuk generate TXT dari tax_ready_to_send
dan kirim ke SFTP production klien.

Schedule : Setiap hari jam 10.00 WIB (03.00 UTC)
Data      : H-1 (data kemarin)
Source    : analytics-integrations-data.ppn_jatim.tax_ready_to_send
Target    : SFTP production (/ftp/uploads)
Archive   : /opt/airflow/tax_archive/archive/
Audit     : analytics-integrations-data.ppn_jatim.tax_integration

Format file:
- Nama : {NOP}_{YYYYMMDD}000000_{OUTLET}.txt
- Isi  : Tanggal|NoBill|DPP_PB1|ServiceCharge|Discount

Notes:
- tax_ready_to_send diisi oleh Scheduled Query jam 09.00 WIB (H-1)
- DAG ini baca dari tax_ready_to_send jam 10.00 WIB
- Buffer 1 jam cukup untuk Scheduled Query selesai

Changelog:
- v1.0 : Initial production daily DAG
"""

from __future__ import annotations

import os
import sys
import logging
from datetime import datetime, timedelta, date

from airflow.sdk import DAG, task
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.sftp.hooks.sftp import SFTPHook

sys.path.insert(0, "/opt/airflow/dags/tax_integration")
from config_tax_integration import (
    BQ_CONN_ID, GCP_PROJECT,
    ALL_BRANCHES, INDIVIDUAL_BRANCHES, GROUPED_BRANCHES,
    NOP_GROUP_CONFIG,
    LOCAL_PENDING_DIR, LOCAL_ARCHIVE_DIR,
    get_file_jobs, format_nobill, format_amount,
    insert_status_row,
)

log = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────────────────────
SFTP_CONN_ID    = "sftp_tax_integration_production"
SFTP_REMOTE_DIR = "/ftp/uploads"
STAGING_TABLE   = "analytics-integrations-data.ppn_jatim.tax_ready_to_send"

# ─────────────────────────────────────────────────────────────
# DEFAULT ARGS
# ─────────────────────────────────────────────────────────────
default_args = {
    "owner"          : "data-engineer",
    "depends_on_past": False,
    "retries"        : 2,
    "retry_delay"    : timedelta(minutes=10),
}

# ─────────────────────────────────────────────────────────────
# DAG
# ─────────────────────────────────────────────────────────────
with DAG(
    dag_id          = "dag_tax_daily_production",
    default_args    = default_args,
    description     = "Daily generate TXT dari tax_ready_to_send → SFTP production (H-1)",
    schedule        = "0 3 * * *",       # Jam 10.00 WIB = 03.00 UTC
    start_date      = datetime(2026, 6, 4),
    catchup         = True,              # Auto-run untuk hari yang terlewat
    max_active_runs = 1,                 # Hindari overlap
    tags            = ["tax", "pos", "sftp", "ppn-jatim", "production", "daily"],
) as dag:

    @task(task_id="generate_and_upload")
    def generate_and_upload(data_interval_start=None, **context):
        """
        1. Ambil target_date = H-1 dari logical_date
        2. Baca data dari tax_ready_to_send untuk target_date
        3. Generate file TXT per branch / NOP group
        4. Upload ke SFTP production
        5. Pindah ke archive/ sebagai audit trail
        6. Insert status ke tax_integration

        Format nama file : {NOP}_{YYYYMMDD}000000_{OUTLET}.txt
        Format isi file  : Tanggal|NoBill|DPP_PB1|ServiceCharge|Discount
        """
        # logical_date - 1 = data H-1
        # Bekerja untuk scheduled run maupun manual trigger
        logical_date = context["logical_date"]
        target_date  = logical_date.date() - timedelta(days=1)

        log.info(f"[DAILY] Run date: {logical_date.date()} | Target date (H-1): {target_date}")

        hook      = BigQueryHook(gcp_conn_id=BQ_CONN_ID, use_legacy_sql=False)
        client    = hook.get_client(project_id=GCP_PROJECT)
        sftp_hook = SFTPHook(ssh_conn_id=SFTP_CONN_ID)

        os.makedirs(LOCAL_PENDING_DIR, exist_ok=True)
        os.makedirs(LOCAL_ARCHIVE_DIR, exist_ok=True)

        # Baca data dari tax_ready_to_send untuk target_date
        query = """
            SELECT
                branch_id,
                no_bill                 AS NoBill,
                tanggal,
                dpp_pb1                 AS DPP_PB1,
                service_charge          AS ServiceCharge,
                discount                AS Discount
            FROM `{table}`
            WHERE order_date = '{tdate}'
            ORDER BY branch_id, tanggal
        """.format(
            table = STAGING_TABLE,
            tdate = str(target_date),
        )

        df = client.query(query).to_dataframe()

        if df.empty:
            log.warning(f"[DAILY] No data in tax_ready_to_send for {target_date}. Scheduled Query mungkin belum jalan.")
            return {"success": 0, "failed": 0, "skipped": 0}

        log.info(f"[DAILY] {len(df)} rows, {df['branch_id'].nunique()} branches for {target_date}")

        # Get file jobs — handle individual branch dan NOP group
        jobs = get_file_jobs(df, target_date)

        if not jobs:
            log.warning(f"[DAILY] No jobs generated for {target_date}")
            return {"success": 0, "failed": 0, "skipped": 0}

        total_success = 0
        total_failed  = 0
        total_skipped = 0
        all_failed    = []

        for job in jobs:
            filename     = job["filename"]
            branches     = job["branches"]
            job_df       = job["df"]
            pending_path = os.path.join(LOCAL_PENDING_DIR, filename)
            archive_path = os.path.join(LOCAL_ARCHIVE_DIR, filename)
            remote_path  = f"{SFTP_REMOTE_DIR}/{filename}"

            # Idempotency — skip kalau sudah ada di archive
            if os.path.exists(archive_path):
                log.info(f"[DAILY] {filename} already archived, skip.")
                total_skipped += 1
                continue

            # Generate file TXT
            # Format: Tanggal|NoBill|DPP_PB1|ServiceCharge|Discount
            out_df = job_df[[
                "tanggal", "NoBill", "DPP_PB1", "ServiceCharge", "Discount"
            ]].rename(columns={"tanggal": "Tanggal"}).copy()

            out_df["NoBill"]        = out_df["NoBill"].apply(format_nobill)
            out_df["DPP_PB1"]       = out_df["DPP_PB1"].apply(format_amount)
            out_df["ServiceCharge"] = out_df["ServiceCharge"].apply(format_amount)
            out_df["Discount"]      = out_df["Discount"].apply(format_amount)

            out_df.to_csv(pending_path, sep="|", index=False, header=False, lineterminator="\n")

            if not os.path.exists(pending_path):
                log.error(f"[DAILY] FILE NOT FOUND after write: {pending_path}")
                total_failed += 1
                all_failed.append(filename)
                continue

            size = os.path.getsize(pending_path)
            log.info(f"[DAILY] Generated: {filename} — {len(out_df)} rows ({branches}) — {size} bytes")

            # Upload ke SFTP production
            try:
                sftp_hook.store_file(remote_path, pending_path)
                log.info(f"[SFTP] Uploaded: {filename}")
                total_success += 1

                # Pindah ke archive
                os.rename(pending_path, archive_path)
                log.info(f"[ARCHIVE] Archived: {filename}")

                # Insert audit untuk semua branch dalam job
                for branch_id in branches:
                    try:
                        insert_status_row(
                            client      = client,
                            branch_id   = branch_id,
                            target_date = target_date,
                            status      = "sent",
                        )
                    except Exception as bq_err:
                        log.warning(f"[AUDIT] BQ insert failed for {branch_id} (non-critical): {bq_err}")

            except Exception as e:
                log.error(f"[SFTP] Failed: {filename} — {e}")
                total_failed += 1
                all_failed.append(filename)

                # Insert audit failed
                for branch_id in branches:
                    try:
                        insert_status_row(
                            client      = client,
                            branch_id   = branch_id,
                            target_date = target_date,
                            status      = "failed",
                            error_msg   = str(e),
                        )
                    except Exception as bq_err:
                        log.warning(f"[AUDIT] BQ insert failed for {branch_id} (non-critical): {bq_err}")

                if os.path.exists(pending_path):
                    os.remove(pending_path)

        log.info(
            f"[SUMMARY] Date: {target_date} | "
            f"Success: {total_success} | "
            f"Failed: {total_failed} | "
            f"Skipped: {total_skipped}"
        )

        if all_failed:
            raise ValueError(
                f"[SFTP] {total_failed} file(s) failed: {all_failed}"
            )

        return {
            "success": total_success,
            "failed" : total_failed,
            "skipped": total_skipped,
        }

    generate_and_upload()
