import requests
import xml.etree.ElementTree as ET
from time import sleep, time
import datetime
import os
import sys
import logging
import json
from dotenv import load_dotenv
import sqlite3

load_dotenv()

logging.basicConfig(filename=os.getenv('LOG_FILE', 'app.log'), level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

api_key = os.getenv('API_KEY')
webhook = os.getenv('WEBHOOK')
# Self-hosted deployments talk to their own maki instance over the
# container network instead of maki.kractero.com.
base_url = os.getenv('MAKI_BASE_URL', 'https://maki.kractero.com').rstrip('/')

# Optional ns-cas coordination: acquire a ticket before each NS call and
# report the quota headers back, so this poller shares the LAN quota
# budget instead of spending it uncoordinated. Unset keeps direct calls.
cas_url = os.getenv('CAS_URL', '').rstrip('/')
cas_appliance_id = os.getenv('CAS_APPLIANCE_ID', 'maki')
cas_priority = os.getenv('CAS_PRIORITY_CLASS', 'P3_LOW')

def _iso(ts):
    return datetime.datetime.fromtimestamp(ts, tz=datetime.timezone.utc).isoformat().replace('+00:00', 'Z')

def cas_acquire():
    queued_at = time()
    response = requests.post(
        f"{cas_url}/acquire",
        json={"appliance_id": cas_appliance_id, "priority_class": cas_priority, "backlog": 0},
        timeout=35,
    )
    if response.status_code != 200:
        raise RuntimeError(f"CAS acquire HTTP {response.status_code}")
    token = response.json().get("token", "")
    if not token:
        raise RuntimeError("CAS granted no ticket")
    return token, queued_at, time()

def cas_acquire_with_retry():
    for attempt in range(3):
        try:
            return cas_acquire()
        except (requests.RequestException, RuntimeError) as exc:
            logging.warning(f"CAS acquire failed (attempt {attempt + 1}): {exc}")
            if attempt < 2:
                sleep(2)
    notify("Bazaar failed to acquire a CAS ticket")
    sys.exit("Exiting script due to failure to acquire CAS ticket.")

def cas_report(token, queued_at, acquired_at, sent_at, recv_at, response):
    if response.status_code != 429 and not (response.headers.get('RateLimit-Remaining') or response.headers.get('RateLimit-Limit')):
        return
    def _int(name):
        try:
            return int(response.headers.get(name, ""))
        except (TypeError, ValueError):
            return 0
    payload = {
        "token": token,
        "appliance_id": cas_appliance_id,
        "priority_class": cas_priority,
        "queued_at": _iso(queued_at),
        "acquired_at": _iso(acquired_at),
        "api_sent_at": _iso(sent_at),
        "api_recv_at": _iso(recv_at),
        "ns_remaining": _int('RateLimit-Remaining'),
        "ns_reset": _int('RateLimit-Reset'),
        "ns_rate_limit": _int('RateLimit-Limit'),
        "ns_policy": response.headers.get('RateLimit-Policy', ""),
        "status_code": response.status_code,
        "retry_after": _int('Retry-After'),
    }
    try:
        requests.post(f"{cas_url}/report", json=payload, timeout=2)
    except requests.RequestException:
        logging.warning("could not report CAS ticket", exc_info=True)

def notify(message):
    if webhook:
        requests.post(
            webhook,
            json={"content": message},
            headers={"Accept": "application/json", "Content-Type": "application/json"}
        )

headers = {
    "x-api-key": api_key
}

response = requests.get(f"{base_url}/api/latest-timestamp", headers=headers)

if response.status_code == 200:
    data = response.json()
    sincetime = data['sincetime']
    logging.info(f"Sincetime retrieved successfully: {sincetime}")
else:
    logging.error(f"Failed to get sincetime: {response.status_code} - {response.reason}")
    notify(f"Bazaar failed to get sincetime - {response.status_code} - {response.reason}!")
    sys.exit("Exiting script due to failure to retrieve sincetime.")

db_path = os.getenv('CARDIDS_DB_PATH', '/app/cardids.db')

def getLatestTradesIteratively():
    cards_con = sqlite3.connect(db_path)
    cards_cur = cards_con.cursor()

    timestamp = round(datetime.datetime.now().timestamp())
    batch_num = 0

    while True:
        url = f"https://www.nationstates.net/cgi-bin/api.cgi?q=cards+trades;limit=1000;beforetime={timestamp};sincetime={sincetime}"
        ns_headers = {"User-Agent": "maki by kractero modified rotenaplistan usedby rotenaplistan"}

        cas_token = cas_queued_at = cas_acquired_at = None
        if cas_url:
            cas_token, cas_queued_at, cas_acquired_at = cas_acquire_with_retry()
        sent_at = time()
        response = requests.get(url, headers=ns_headers, timeout=30 if cas_url else None)
        recv_at = time()
        if cas_token:
            cas_report(cas_token, cas_queued_at, cas_acquired_at, sent_at, recv_at, response)

        ratelimit_remaining = response.headers.get('RateLimit-Remaining')
        ratelimit_reset = response.headers.get('RateLimit-Reset')
        retry_after = response.headers.get('Retry-After')

        if response.status_code not in (200, 429):
            logging.error(f"NS returned {response.status_code}")
            notify(f"Bazaar NS fetch failed - {response.status_code}")
            sys.exit("Exiting script due to NationStates response error.")
        
        if response.status_code == 429:
            if cas_url:
                logging.info("Rate limit exceeded (reported to CAS). Re-acquiring.")
                continue
            if retry_after:
                wait_time = int(retry_after) if retry_after else int(ratelimit_reset or 30)
            else:
                wait_time = int(ratelimit_reset) / int(ratelimit_remaining) if ratelimit_remaining else int(ratelimit_reset)
            logging.info(f"Rate limit exceeded. Sleeping for {wait_time} seconds.")
            sleep(wait_time)
            continue

        root = ET.fromstring(response.text)
        trades = root.findall('.//TRADE')

        if not trades:
            logging.info("No more trades found.")
            break

        data = []
        for trade_elem in trades:
            buyer = trade_elem.find('BUYER').text
            card_id = trade_elem.find('CARDID').text
            category = trade_elem.find('CATEGORY').text
            if category == "ultra-rare":
                category = 'ur'
            else:
                category = category[0]
            price = trade_elem.find('PRICE').text if trade_elem.find('PRICE') is not None else 0.0
            season = trade_elem.find('SEASON').text
            seller = trade_elem.find('SELLER').text
            ts = trade_elem.find('TIMESTAMP').text
            # cardids.db is a local seed file; if it (or its table) is
            # missing, record trades with a null name instead of dying.
            try:
                cards_cur.execute("SELECT name FROM cards WHERE id = ?", (card_id,))
                found = cards_cur.fetchone()
            except sqlite3.Error:
                found = None
            name = found[0] if found else None

            entry = {
                "buyer": buyer,
                "card_id": int(card_id),
                "category": category,
                "price": float(price) if price else 0.0,
                "season": int(season),
                "seller": seller,
                "timestamp": int(ts),
                "card_name": name
            }
            data.append(entry)

        insert_headers = {
            "x-api-key": api_key,
            'Accept': 'application/json',
            'Content-Type': 'application/json'
        }
        for i in range(0, len(data), 1000):
            chunk = data[i:i + 1000]
            batch_num += 1
            resp = requests.post(
                f"{base_url}/api/insert",
                data=json.dumps({"trades": chunk}).encode('utf-8'),
                headers=insert_headers
            )
            if resp.status_code == 200:
                logging.info(f"Trades inserted successfully (batch {batch_num}).")
            else:
                logging.error(f"Failed to insert trades: {resp.status_code} - {resp.reason}")
                notify(f"Bazaar failed to insert trades - {resp.status_code} - {resp.reason}!")
                sys.exit("Exiting script due to failed trade insertion.")

        timestamp = trades[-1].find('TIMESTAMP').text

        if cas_url:
            continue
        if ratelimit_remaining and int(ratelimit_remaining) > 0:
            wait_time = int(ratelimit_reset) / int(ratelimit_remaining)
            logging.info(f"Rate limit remaining. Sleeping for {wait_time} seconds.")
            sleep(wait_time)
        else:
            wait_time = int(ratelimit_reset)
            logging.info(f"Sleeping for {wait_time} seconds until rate limit reset.")
            sleep(wait_time)

    cards_con.close()

getLatestTradesIteratively()
