"""Private status and audited single-customer lookup Cloud Run endpoints."""
import os
from datetime import date
from uuid import uuid4

from flask import Flask, jsonify, request
from google.auth.transport.requests import Request
from google.oauth2 import id_token

from services.common import CUSTOMER, log, token_for
from services.warehouse import client, scalar, send_query

DATASETS = {"operations", "daily_sales"}


def status_app():
    app = Flask(__name__)
    project = os.environ["GCP_PROJECT"]
    bq = client(project)

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.get("/v1/datasets/<name>/partitions/<day>")
    def partition(name, day):
        if name not in DATASETS:
            return jsonify(error="unknown_dataset"), 404
        try:
            business_date = date.fromisoformat(day)
        except ValueError:
            return jsonify(error="invalid_date"), 400
        rows = list(send_query(bq, f"""
            SELECT * EXCEPT(signature) FROM `{project}.ops.partition_status`
            WHERE dataset = @dataset AND business_date = @day
        """, [scalar("dataset", "STRING", name), scalar("day", "DATE", business_date)]))
        if not rows:
            return jsonify(error="partition_not_published"), 404
        row = dict(rows[0])
        return jsonify({key: value.isoformat() if hasattr(value, "isoformat") else value
                        for key, value in row.items()})

    @app.get("/v1/datasets/<name>/freshness")
    def freshness(name):
        if name not in DATASETS:
            return jsonify(error="unknown_dataset"), 404
        row = next(iter(send_query(bq, f"""
            SELECT MAX(last_refresh) AS last_refresh, MAX(source_end) AS source_end,
              TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(source_end), MINUTE) AS lag_minutes,
              MAX(IF(status='FINAL',business_date,NULL)) AS latest_final_date
            FROM `{project}.ops.partition_status` WHERE dataset=@dataset
        """, [scalar("dataset", "STRING", name)])))
        return jsonify({key: value.isoformat() if hasattr(value, "isoformat") else value
                        for key, value in dict(row).items()})

    return app


def lookup_app():
    app = Flask(__name__)
    project = os.environ["GCP_PROJECT"]
    bq = client(project)
    key = os.environ["TOKEN_KEY"].encode()
    auth_request = Request()

    @app.get("/health")
    def health():
        return {"status": "ok"}

    @app.post("/v1/customers:lookup")
    def lookup():
        payload = request.get_json(silent=True)
        customer_id = str(payload.get("customer_id", "")) if isinstance(payload, dict) else ""
        run_id = uuid4().hex
        bearer = request.headers.get("Authorization", "")
        if not bearer.startswith("Bearer ") or request.headers.get("X-Serverless-Authorization"):
            return jsonify(error="iam_bearer_required"), 401
        try:
            # Cloud Run validates the same Authorization credential including audience/IAM.
            claims = id_token.verify_oauth2_token(bearer[7:], auth_request)
            who = claims.get("email") if claims.get("email_verified") else claims["sub"]
        except (ValueError, KeyError):
            return jsonify(error="identity_verification_failed"), 401
        token = token_for(customer_id, key) if CUSTOMER.fullmatch(customer_id) else None
        params = [scalar("token", "STRING", token), scalar("actor", "STRING", who),
                  scalar("run_id", "STRING", run_id)]
        rows = list(send_query(bq, f"""
            CREATE TEMP TABLE response AS
            SELECT customer_id, name, email, phone, address
            FROM `{project}.vault.people` WHERE customer_token=@token LIMIT 1;
            INSERT INTO `{project}.vault.lookup_audit`
            SELECT @run_id, @actor, @token, CURRENT_TIMESTAMP(),
                   IF(EXISTS(SELECT 1 FROM response), 'FOUND', 'NO_MATCH');
            SELECT * FROM response;
        """, params))
        log("pii_lookup_audited", run_id, found=bool(rows))
        if not rows:
            return jsonify(error="customer_not_found", request_id=run_id), 404
        return jsonify(request_id=run_id, contact=dict(rows[0]))

    return app
