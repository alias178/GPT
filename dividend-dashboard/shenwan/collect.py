"""Collect confirmed Shenwan daily data and optionally archive it on the dashboard."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, time, timedelta, timezone
from hashlib import sha256
import json
import math
import os
import ssl
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener, urlopen


API = "https://www.swsresearch.com/institute-sw/api/"
PAGE = "https://www.swsresearch.com/institute_sw/allIndex/analysisIndex"
CERT_URL = "https://cacerts.digicert.com/GeoTrustG2TLSCNRSA4096SHA2562022CA1.crt"
CERT_SHA = "05dc9edc0fddfa975a1432ef806ec780078b5362ad45af76db15c907630db25d"
CSI = "https://www.csindex.com.cn/csindex-home/perf/index-perf"
SITE = "https://dividend-strategy-dashboard.my-fund-4877.chatgpt.site"
WRITE_URL = SITE + "/ingest-shenwan"
CODES = ("801780", "801950", "801960", "801030", "801160", "801170", "801120", "801110")
CHINA = timezone(timedelta(hours=8))


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def read(request, context=None, authenticated=False):
    for attempt in range(3):
        try:
            opened = (build_opener(NoRedirect()).open(request, timeout=35)
                      if authenticated else urlopen(request, context=context, timeout=25))
            with opened as response:
                return response.read()
        except (URLError, TimeoutError) as error:
            if attempt == 2 or (isinstance(error, HTTPError) and
                                error.code not in {409, 429, 500, 502, 503, 504, 508, 530}):
                raise
            sleep(2 ** attempt)


def source_json(url, query, context=None):
    req = Request(url + "?" + urlencode(query), headers={
        "User-Agent": "Mozilla/5.0", "Referer": PAGE, "Accept": "application/json"})
    try:
        payload = json.loads(read(req, context))
    except (URLError, TimeoutError) as error:
        label = query.get("swindexcode") or query.get("indexCode")
        status = f"HTTP {error.code}" if isinstance(error, HTTPError) else type(error).__name__
        raise ValueError(f"{url} ({label}): {status} after retries.") from None
    if payload.get("code") != "200":
        raise ValueError("The publisher rejected the request.")
    return payload["data"]


def date_limits(explicit):
    now = datetime.now(CHINA)
    cutoff = now.date() if now.time() >= time(19, 45) else now.date() - timedelta(days=1)
    if explicit:
        if not cutoff - timedelta(days=13) <= explicit <= cutoff:
            raise ValueError("The requested date is outside the verified backfill window.")
        return explicit, explicit
    return cutoff - timedelta(days=6), cutoff


def confirm_days(start, end):
    data = source_json(CSI, dict(indexCode="000922", startDate=start.strftime("%Y%m%d"),
                                 endDate=end.strftime("%Y%m%d")))
    days = {date.fromisoformat(row["tradeDate"]) for row in data
            if row["indexCode"] == "000922" and row["close"] > 0 and row["tradingValue"] > 0}
    return sorted(day.isoformat() for day in days if start <= day <= end and day.weekday() < 5)


def fetch_sector(code, days, context):
    report = source_json(API + "index_analysis/index_analysis_report/", dict(
        page=1, page_size=50, index_type="一级行业", start_date=days[0], end_date=days[-1],
        type="DAY", swindexcode=code), context)
    if report["count"] != len(report["results"]):
        raise ValueError(f"Incomplete report for {code}.")
    closes = {r["bargaindate"][:10]: r for r in report["results"] if r["swindexcode"] == code}
    if not set(days).intersection(closes):
        print(f"{code}: no Shenwan valuation report for {', '.join(days)}.", flush=True)
        return []
    trend = source_json(API + "index_publish/trend/", dict(swindexcode=code, period="DAY"), context)
    market = {r["bargaindate"][:10]: r for r in trend if r["swindexcode"] == code}
    result = []
    for day in days:
        if day not in closes or day not in market:
            print(f"{day}: {code} close or valuation has not been published.")
            continue
        r, m = closes[day], market[day]
        close = float(r["closeindex"])
        if close != round(float(m["closeindex"]), 2):
            raise ValueError(f"{day}: {code} close differs between official releases.")
        fields = {"close": close, "pe": float(r["pe"]), "pb": float(r["pb"]), "amount": float(m["bargainsum"])}
        if not all(math.isfinite(value) and value > 0 for value in fields.values()):
            raise ValueError(f"{day}: {code} contains invalid fields.")
        result.extend(dict(date=day, code=code + ".SWI", field=field, value=value)
                      for field, value in fields.items())
    return result


def site_token():
    url = os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"]
    separator = "&" if "?" in url else "?"
    headers = {"Authorization": "Bearer " + os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"]}
    request = Request(url + separator + urlencode({"audience": WRITE_URL}), headers=headers)
    return json.loads(read(request, authenticated=True))["value"]


def write_rows(rows, days):
    request = Request(WRITE_URL, data=json.dumps(rows).encode(),
                      headers={"Content-Type": "application/json", "Authorization": "Bearer " + site_token()},
                      method="POST")
    result = json.loads(read(request, authenticated=True))
    if result.get("acceptedDates") != days:
        raise ValueError("The dashboard did not confirm all requested market dates.")
    archive = json.loads(read(Request(SITE + "/public-observations.json",
                                      headers={"Cache-Control": "no-cache"})))
    wanted = {(r["date"], r["code"], r["field"]): r["value"] for r in rows}
    actual = {(r["date"], r["code"], r["field"]): r["value"] for r in archive if r["source"] == "SW"}
    if any(actual.get(key) != value for key, value in wanted.items()):
        raise ValueError("Stored observations did not match the submitted batch.")
    dashboard = json.loads(read(Request(SITE + "/data.json", headers={"Cache-Control": "no-cache"})))
    last = days[-1]
    index = dashboard["dates"].index(last)
    for asset in (a for a in dashboard["assets"] if a["group"] == "sector"):
        code = asset["code"]
        if any(wanted[last, code, field] != asset["publicValuations"][field][index] for field in ("pe", "pb")):
            raise ValueError(f"Dashboard valuations were not updated: {code}")
    print(f"Site write and dashboard readback verified. Added {result['added']} observations.")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=date.fromisoformat)
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args()
    days = confirm_days(*date_limits(args.date))
    if not days:
        if args.date:
            raise ValueError("No confirmed session for the requested date.")
        print("The publisher returned no sessions in the selected window.")
        return
    print("Trading days verified by CSI: " + ", ".join(days), flush=True)
    cert = read(Request(CERT_URL))
    if sha256(cert).hexdigest() != CERT_SHA:
        raise ValueError("The intermediate certificate fingerprint did not match.")
    context = ssl.create_default_context(cadata=ssl.DER_cert_to_PEM_cert(cert))
    # Preserve the system root certificates as well as the publisher's intermediate.
    context.load_default_certs()
    print("DigiCert intermediate verified. Checking Shenwan issuer records.", flush=True)
    with ThreadPoolExecutor(max_workers=4) as pool:
        batches = pool.map(lambda code: fetch_sector(code, days, context), CODES)
        rows = [row for batch in batches for row in batch]
    complete = [day for day in days if sum(row["date"] == day for row in rows) == len(CODES) * 4]
    if complete:
        rows = [row for row in rows if row["date"] in complete]
        print(f"Publisher verified {len(complete)} sessions through {complete[-1]}, "
              f"{len(rows)} observations (8 industries × 4 fields).", flush=True)
        if args.write:
            write_rows(rows, complete)
    missing = sorted(set(days) - set(complete))
    if missing:
        raise ValueError("Incomplete Shenwan sessions; retry on the next run: " + ", ".join(missing))


if __name__ == "__main__":
    try:
        main()
    except (HTTPError, URLError, TimeoutError, ValueError, KeyError) as error:
        # Never print authenticated request URLs, headers, or response bodies.
        if isinstance(error, HTTPError):
            print(f"Publisher or dashboard returned HTTP {error.code}.")
        elif isinstance(error, (URLError, TimeoutError)):
            print(f"Network request failed: {type(error).__name__}.")
        else:
            print(str(error))
        raise SystemExit(1)

