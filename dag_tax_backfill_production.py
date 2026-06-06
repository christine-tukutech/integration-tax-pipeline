"""
DAG: Tax Integration — Backfill (SFTP Testing)
================================================
DAG backfill untuk generate TXT dari tax_ready_to_send
dan kirim ke SFTP testing.

Source  : analytics-integrations-data.ppn_jatim.tax_ready_to_send
Target  : SFTP testing (sftp_tax_integration_test)
Archive : /opt/airflow/tax_archive/archive/
Audit   : analytics-integrations-data.ppn_jatim.tax_integration

Cara pakai:
1. Pastikan tax_ready_to_send sudah terisi untuk range tanggal yang diinginkan
2. Buka Airflow UI → DAG: dag_tax_backfill_prod
3. Klik Trigger DAG w/ config
4. Isi start_date dan end_date (YYYY-MM-DD)
5. Trigger

Format file output:
- Nama : {NOP}_{YYYYMMDD}000000_{OUTLET}.txt
- Isi  : Tanggal|NoBill|DPP_PB1|ServiceCharge|Discount

Changelog:
- v1.0 : Initial backfill DAG
- v2.0 : Refactor — source dari tax_ready_to_send, kolom DPP_PB1
"""

from __future__ import annotations

import os
import sys
import logging
from datetime import datetime, timedelta, date
from typing import List

from airflow.sdk import DAG, task
from airflow.sdk.definitions.param import Param
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.sftp.hooks.sftp import SFTPHook

sys.path.insert(0, "/opt/airflow/dags/tax_integration")
from config_tax_integration import (
    BQ_CONN_ID, GCP_PROJECT,
    ALL_BRANCHES, INDIVIDUAL_BRANCHES, GROUPED_BRANCHES,
    NOP_GROUP_CONFIG,
    LOCAL_PENDING_DIR, LOCAL_ARCHIVE_DIR,
    get_date_range, get_file_jobs,
    format_nobill, format_amount,
    insert_status_row,
)

log = logging.getLogger(__name__)

# ─────────────────────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────────────────────
SFTP_CONN_ID    = "sftp_tax_integration_production"
SFTP_REMOTE_DIR = "/ftp/uploads"
STAGING_TABLE   = "analytics-integrations-data.ppn_jatim.tax_ready_to_send"
AUDIT_TABLE     = "analytics-integrations-data.ppn_jatim.tax_integration"

# ─────────────────────────────────────────────────────────────
# DEFAULT ARGS
# ─────────────────────────────────────────────────────────────
default_args = {
    "owner"          : "data-engineer",
    "depends_on_past": False,
    "retries"        : 1,
    "retry_delay"    : timedelta(minutes=5),
}

# ─────────────────────────────────────────────────────────────
# DAG
# ─────────────────────────────────────────────────────────────
with DAG(
    dag_id       = "dag_tax_backfill_production",
    default_args = default_args,
    description  = "Backfill generate TXT dari tax_ready_to_send → SFTP production",
    schedule     = None,
    start_date   = datetime(2026, 3, 1),
    catchup      = False,
    params       = {
        "start_date": Param(
            default     = "2026-05-01",
            type        = "string",
            format      = "date",
            title       = "Start Date",
            description = "Tanggal awal backfill (YYYY-MM-DD). Pastikan tax_ready_to_send sudah terisi untuk range ini.",
        ),
        "end_date": Param(
            default     = "2026-05-31",
            type        = "string",
            format      = "date",
            title       = "End Date",
            description = "Tanggal akhir backfill (YYYY-MM-DD).",
        ),
    },
    tags = ["tax", "pos", "sftp", "ppn-jatim", "backfill", "production"],
) as dag:

    # ─────────────────────────────────────────────────────────
    # TASK: GENERATE TXT + UPLOAD SFTP + ARCHIVE
    # Single task — fix Airflow v3 process isolation
    # ─────────────────────────────────────────────────────────
    @task(task_id="generate_and_upload")
    def generate_and_upload(**context):
        """
        Per tanggal dalam range:
        1. Baca dari tax_ready_to_send
        2. Generate file TXT per branch
        3. Upload ke SFTP testing
        4. Pindah ke archive/
        5. Insert status ke tax_integration (audit)

        Format nama file : {NOP}_{YYYYMMDD}000000_{OUTLET}.txt
        Format isi file  : Tanggal|NoBill|DPP_PB1|ServiceCharge|Discount
        """
        start_date = context["params"]["start_date"]
        end_date   = context["params"]["end_date"]
        date_list  = get_date_range(start_date, end_date)

        log.info(f"[BACKFILL] Range: {start_date} s/d {end_date} ({len(date_list)} hari)")

        hook      = BigQueryHook(gcp_conn_id=BQ_CONN_ID, use_legacy_sql=False)
        client    = hook.get_client(project_id=GCP_PROJECT)
        sftp_hook = SFTPHook(ssh_conn_id=SFTP_CONN_ID)

        os.makedirs(LOCAL_PENDING_DIR, exist_ok=True)
        os.makedirs(LOCAL_ARCHIVE_DIR, exist_ok=True)

        total_success = 0
        total_failed  = 0
        total_skipped = 0
        all_failed    = []

        for target_date in date_list:

            # Baca data dari tax_ready_to_send untuk tanggal ini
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
                log.warning(f"[BACKFILL] No data in tax_ready_to_send for {target_date}, skip.")
                total_skipped += 1
                continue

            log.info(f"[BACKFILL] {target_date} — {len(df)} rows, {df['branch_id'].nunique()} branches")

            # Get file jobs — handle individual branch dan NOP group
            jobs = get_file_jobs(df, target_date)

            if not jobs:
                log.warning(f"[BACKFILL] No jobs for {target_date}, skip.")
                total_skipped += 1
                continue

            for job in jobs:
                filename     = job["filename"]
                branches     = job["branches"]
                job_df       = job["df"]
                pending_path = os.path.join(LOCAL_PENDING_DIR, filename)
                archive_path = os.path.join(LOCAL_ARCHIVE_DIR, filename)
                remote_path  = f"{SFTP_REMOTE_DIR}/{filename}"

                # Skip kalau sudah ada di archive (idempotency)
                if os.path.exists(archive_path):
                    log.info(f"[BACKFILL] {filename} already archived, skip.")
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
                    log.error(f"[BACKFILL] FILE NOT FOUND after write: {pending_path}")
                    total_failed += 1
                    all_failed.append(filename)
                    continue

                size = os.path.getsize(pending_path)
                log.info(f"[BACKFILL] Generated: {filename} — {len(out_df)} rows ({branches}) — {size} bytes")

                # Upload ke SFTP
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

                    # Insert audit failed untuk semua branch dalam job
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
            f"[SUMMARY] Success: {total_success} | "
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
