"""getfit-whoop v1.3 (2026-09-20) — v1.2 + coach sharing: shares.coach (explicit opt-in, default off,
  consent timestamps) and coach-only routes GET /whoop/coach/summary, GET /whoop/coach/{sub}.
getfit-whoop v1.2 (2026-09-19) — v1.1 + /whoop/today and status.latest honor the athlete's shares.
getfit-whoop v1.1 (2026-09-19) — v1 + User-Agent on WHOOP calls (Cloudflare 1010) + utf-8 pages.
getfit-whoop v1 (2026-09-19) — WHOOP integration on the Strava pattern.

Routes (API Gateway getfit-api, JWT authorizer on the /me-style ones):
  GET  /whoop/connect      JWT  -> {"authorizeUrl"}  (state row, 10 min)
  GET  /whoop/callback     public  OAuth redirect; stores tokens on USER#sub / WHOOP
  POST /whoop/webhook      public  signed by WHOOP (X-WHOOP-Signature); fetches the changed record
  GET  /whoop/status       JWT  -> connected?, since, shares{}, latest day
  POST /whoop/settings     JWT  body {"shares": {"recovery":bool,"sleep":bool,"strain":bool,"workouts":bool,"weight":bool}}
  GET  /whoop/today        JWT  -> last 7 WHOOPDAY rows (newest first) for the Today banner
  POST /whoop/disconnect   JWT  revokes at WHOOP, deletes the row (keeps WHOOPDAY history)
  event {"task":"reconcile"}   EventBridge daily: re-pulls yesterday+today for everyone connected

Data:
  USER#<sub> / WHOOP            tokens, whoopUserId, connectedAt, shares{}, lastEventAt
  USER#<sub> / WHOOPDAY#<date>  recovery, hrv, rhr, spo2, skinTemp, sleepHours, sleepPerf,
                                sleepEfficiency, strain, kcal, workouts[], updatedAt
  USER#<sub> / BENCH#<movement>#<date>  weight -> a benchmark row, only if
                                WHOOP_WEIGHT_MOVEMENT is set (see env) and shares.weight
  WHOOPSTATE#<state> / STATE    OAuth state, 10 min TTL
  WHOOPTRACE#<trace_id> / TRACE webhook de-dup, 1 day

Env: WHOOP_CLIENT_ID, WHOOP_CLIENT_SECRET, optional WHOOP_WEIGHT_MOVEMENT (e.g. "Bodyweight"),
     optional WHOOP_WEIGHT_UNIT ("lb" default; WHOOP returns kg, we convert).
The athlete chooses what to share; nothing is stored for a category they turned off.
"""
import json, os, time, uuid, hmac, hashlib, base64, datetime
import urllib.request, urllib.parse, urllib.error
from decimal import Decimal
import boto3
from boto3.dynamodb.conditions import Key, Attr

TABLE = boto3.resource("dynamodb").Table("GetFit")
CID = os.environ["WHOOP_CLIENT_ID"]
SECRET = os.environ["WHOOP_CLIENT_SECRET"]
WEIGHT_MOVEMENT = os.environ.get("WHOOP_WEIGHT_MOVEMENT", "")   # blank = don't write benchmarks yet
WEIGHT_UNIT = os.environ.get("WHOOP_WEIGHT_UNIT", "lb")
API_BASE = "https://tpvbxdx648.execute-api.us-east-1.amazonaws.com"
WHOOP = "https://api.prod.whoop.com"
UA = {"User-Agent": "GETFIT/1.1 (+https://www.gregsendurancetraining.com)", "Accept": "application/json"}
SCOPES = "offline read:recovery read:sleep read:cycles read:workout read:body_measurement read:profile"
DEFAULT_SHARES = {"recovery": True, "sleep": True, "strain": True, "workouts": False, "weight": False, "coach": False}
SPORT_NAMES = {0: "Running", 1: "Cycling", 16: "Baseball", 17: "Basketball", 18: "Rowing", 33: "Swimming",
               45: "Weightlifting", 48: "Functional Fitness", 52: "Hiking", 63: "Walking", 70: "Meditation",
               71: "Other", 82: "Track & Field", 96: "HIIT", 97: "Spin", 123: "Strength Trainer"}

# ---------- helpers ----------
def _json_default(o):
    if isinstance(o, Decimal): return int(o) if o % 1 == 0 else float(o)
    raise TypeError(f"not serializable: {type(o).__name__}")

def _resp(code, body, headers=None):
    h = {"Content-Type": "application/json"}
    if headers: h.update(headers)
    return {"statusCode": code, "headers": h, "body": json.dumps(body, default=_json_default)}

def _html(code, text):
    return {"statusCode": code, "headers": {"Content-Type": "text/html; charset=utf-8"},
            "body": f"<html><body style='font-family:-apple-system;text-align:center;padding-top:80px'>"
                    f"<h2>{text}</h2><p>You can return to the GET FIT app.</p></body></html>"}

def _body(event):
    try: return json.loads(event.get("body") or "{}")
    except ValueError: return {}

def _num(v, nd=1):
    try: return Decimal(str(round(float(v), nd)))
    except (TypeError, ValueError): return None

def _post_form(url, data, headers=None):
    h = dict(UA); h.update(headers or {})
    req = urllib.request.Request(url, data=urllib.parse.urlencode(data).encode(), method="POST", headers=h)
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read() or b"{}")

def _get(url, token):
    req = urllib.request.Request(url, headers={**UA, "Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())

def _delete(url, token):
    req = urllib.request.Request(url, headers={**UA, "Authorization": f"Bearer {token}"}, method="DELETE")
    with urllib.request.urlopen(req, timeout=10) as r:
        return r.status

def _fresh_token(rec):
    if int(rec.get("expiresAt", 0)) > time.time() + 60:
        return rec["accessToken"]
    try:
        tok = _post_form(f"{WHOOP}/oauth/oauth2/token", {
            "client_id": CID, "client_secret": SECRET,
            "grant_type": "refresh_token", "refresh_token": rec["refreshToken"],
            "scope": "offline"})
    except urllib.error.HTTPError as e:
        print(f"whoop refresh failed {e.code}: {e.read()[:200]}"); return None
    if "access_token" not in tok:
        print(f"whoop refresh failed: {tok}"); return None
    TABLE.update_item(Key={"PK": rec["PK"], "SK": "WHOOP"},
        UpdateExpression="SET accessToken=:a, refreshToken=:r, expiresAt=:e",
        ExpressionAttributeValues={":a": tok["access_token"],
            ":r": tok.get("refresh_token", rec["refreshToken"]),
            ":e": int(time.time()) + int(tok.get("expires_in", 3600))})
    return tok["access_token"]

# fields each share category owns; a category that's off is stripped from responses
SHARE_FIELDS = {
    "recovery": ("recovery", "hrv", "rhr", "spo2", "skinTemp", "recoveryState"),
    "sleep": ("sleepHours", "sleepPerf", "sleepEfficiency", "sleepDeepHours", "sleepRemHours", "respRate", "sleepId"),
    "strain": ("strain", "kcal", "avgHr", "maxHr", "cycleId"),
    "workouts": ("workouts",),
}
def _filter_day(day, shares):
    if not day: return day
    drop = {f for cat, fs in SHARE_FIELDS.items() if not shares.get(cat) for f in fs}
    return {k: v for k, v in day.items() if k not in drop}

def _shares(rec):
    s = dict(DEFAULT_SHARES); s.update({k: bool(v) for k, v in (rec.get("shares") or {}).items()}); return s

def _day_of(iso):
    # WHOOP timestamps are UTC ISO; the athlete's "day" is the local end of sleep.
    # We use the record's own timezone_offset when present, else UTC.
    return (iso or "")[:10]

def _local_day(rec_json, field="end"):
    ts = rec_json.get(field) or rec_json.get("start") or ""
    off = rec_json.get("timezone_offset") or "+00:00"
    try:
        dt = datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))
        sign = 1 if off[0] == "+" else -1
        hh, mm = off[1:].split(":")
        dt = dt + datetime.timedelta(hours=sign * int(hh), minutes=sign * int(mm))
        return dt.date().isoformat()
    except Exception:
        return _day_of(ts)

def _merge_day(sub, day, fields):
    """Upsert fields onto USER#sub / WHOOPDAY#day."""
    fields = {k: v for k, v in fields.items() if v is not None}
    if not fields: return
    names = {f"#f{i}": k for i, k in enumerate(fields)}
    vals = {f":v{i}": v for i, v in enumerate(fields.values())}
    expr = ", ".join(f"{n} = {v}" for n, v in zip(names, vals))
    names["#u"] = "updatedAt"; vals[":u"] = int(time.time())
    names["#t"] = "itemType"; vals[":t"] = "WHOOPDAY"
    names["#d"] = "date"; vals[":d"] = day
    TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": f"WHOOPDAY#{day}"},
        UpdateExpression=f"SET {expr}, #u = :u, #t = :t, #d = :d",
        ExpressionAttributeNames=names, ExpressionAttributeValues=vals)

# ---------- pulls (each respects the athlete's shares) ----------
def _pull_recovery(sub, token, shares, rec_json=None, sleep_id=None):
    if not shares["recovery"]: return
    if rec_json is None:
        if sleep_id:
            sl = _get(f"{WHOOP}/developer/v2/activity/sleep/{sleep_id}", token)
            cyc = sl.get("cycle_id")
            rec_json = _get(f"{WHOOP}/developer/v2/cycle/{cyc}/recovery", token) if cyc else None
            day = _local_day(sl)
        else:
            return
    else:
        day = None
    if not rec_json: return
    sc = rec_json.get("score") or {}
    if day is None:
        day = _day_of(rec_json.get("created_at"))
    _merge_day(sub, day, {"recovery": _num(sc.get("recovery_score"), 0),
                          "hrv": _num(sc.get("hrv_rmssd_milli"), 1),
                          "rhr": _num(sc.get("resting_heart_rate"), 0),
                          "spo2": _num(sc.get("spo2_percentage"), 1),
                          "skinTemp": _num(sc.get("skin_temp_celsius"), 1),
                          "recoveryState": rec_json.get("score_state")})

def _pull_sleep(sub, token, shares, sleep_id):
    if not shares["sleep"]: return
    sl = _get(f"{WHOOP}/developer/v2/activity/sleep/{sleep_id}", token)
    if sl.get("nap"): return
    sc = sl.get("score") or {}; st = sc.get("stage_summary") or {}
    asleep_ms = sum(int(st.get(k) or 0) for k in ("total_light_sleep_time_milli",
                    "total_slow_wave_sleep_time_milli", "total_rem_sleep_time_milli"))
    day = _local_day(sl)
    _merge_day(sub, day, {"sleepHours": _num(asleep_ms / 3.6e6, 2),
                          "sleepPerf": _num(sc.get("sleep_performance_percentage"), 0),
                          "sleepEfficiency": _num(sc.get("sleep_efficiency_percentage"), 0),
                          "sleepDeepHours": _num(int(st.get("total_slow_wave_sleep_time_milli") or 0) / 3.6e6, 2),
                          "sleepRemHours": _num(int(st.get("total_rem_sleep_time_milli") or 0) / 3.6e6, 2),
                          "respRate": _num(sc.get("respiratory_rate"), 1),
                          "sleepId": sleep_id})
    # recovery rides with the sleep in v2 — fetch it now if shared
    if shares["recovery"] and sl.get("cycle_id"):
        try:
            rj = _get(f"{WHOOP}/developer/v2/cycle/{sl['cycle_id']}/recovery", token)
            sc2 = rj.get("score") or {}
            _merge_day(sub, day, {"recovery": _num(sc2.get("recovery_score"), 0),
                                  "hrv": _num(sc2.get("hrv_rmssd_milli"), 1),
                                  "rhr": _num(sc2.get("resting_heart_rate"), 0),
                                  "spo2": _num(sc2.get("spo2_percentage"), 1),
                                  "skinTemp": _num(sc2.get("skin_temp_celsius"), 1),
                                  "recoveryState": rj.get("score_state")})
        except urllib.error.HTTPError as e:
            if e.code != 404: raise

def _pull_cycles(sub, token, shares, start_iso):
    """Day strain comes from cycles; no webhook exists, so reconcile pulls it."""
    if not shares["strain"]: return
    q = urllib.parse.urlencode({"start": start_iso, "limit": 10})
    data = _get(f"{WHOOP}/developer/v2/cycle?{q}", token)
    for c in data.get("records", []):
        sc = c.get("score") or {}
        day = _local_day(c, "start")
        _merge_day(sub, day, {"strain": _num(sc.get("strain"), 1),
                              "kcal": _num(float(sc.get("kilojoule") or 0) / 4.184, 0),
                              "avgHr": _num(sc.get("average_heart_rate"), 0),
                              "maxHr": _num(sc.get("max_heart_rate"), 0),
                              "cycleId": c.get("id")})

def _pull_workout(sub, token, shares, workout_id):
    if not shares["workouts"]: return
    w = _get(f"{WHOOP}/developer/v2/activity/workout/{workout_id}", token)
    sc = w.get("score") or {}
    day = _local_day(w, "start")
    try:
        mins = (datetime.datetime.fromisoformat(w["end"].replace("Z", "+00:00")) -
                datetime.datetime.fromisoformat(w["start"].replace("Z", "+00:00"))).total_seconds() / 60
    except Exception:
        mins = 0
    entry = {"id": workout_id, "sport": w.get("sport_name") or SPORT_NAMES.get(int(w.get("sport_id", -1)), "Workout"),
             "strain": _num(sc.get("strain"), 1), "avgHr": _num(sc.get("average_heart_rate"), 0),
             "maxHr": _num(sc.get("max_heart_rate"), 0), "minutes": _num(mins, 0),
             "distanceMeters": _num(sc.get("distance_meter"), 0), "start": w.get("start")}
    it = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": f"WHOOPDAY#{day}"}).get("Item") or {}
    ws = [x for x in (it.get("workouts") or []) if x.get("id") != workout_id] + [entry]
    _merge_day(sub, day, {"workouts": ws[-20:]})

def _pull_weight(sub, token, shares):
    if not shares["weight"] or not WEIGHT_MOVEMENT: return
    b = _get(f"{WHOOP}/developer/v2/user/measurement/body", token)
    kg = b.get("weight_kilogram")
    if not kg: return
    val = round(float(kg) * 2.20462, 1) if WEIGHT_UNIT == "lb" else round(float(kg), 1)
    today = datetime.date.today().isoformat()
    # change-detection: only append when the value moved from the last stored point
    q = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") &
                    Key("SK").begins_with(f"BENCH#{WEIGHT_MOVEMENT}#"),
                    ScanIndexForward=False, Limit=1)
    last = (q.get("Items") or [None])[0]
    if last and abs(float(last.get("value", 0)) - val) < 0.05: return
    TABLE.put_item(Item={"PK": f"USER#{sub}", "SK": f"BENCH#{WEIGHT_MOVEMENT}#{today}",
        "itemType": "BENCH", "movement": WEIGHT_MOVEMENT, "kind": "bodyweight",
        "value": Decimal(str(val)), "unit": WEIGHT_UNIT, "enteredValue": Decimal(str(val)),
        "dateISO": today, "source": "whoop",
        "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()})

def _reconcile_user(rec):
    sub = rec["PK"].replace("USER#", ""); shares = _shares(rec)
    token = _fresh_token(rec)
    if not token: return "no token"
    start = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=2)).isoformat()
    n = 0
    try:
        if shares["sleep"] or shares["recovery"]:
            q = urllib.parse.urlencode({"start": start, "limit": 5})
            for sl in _get(f"{WHOOP}/developer/v2/activity/sleep?{q}", token).get("records", []):
                if not sl.get("nap"): _pull_sleep(sub, token, shares, sl["id"]); n += 1
        _pull_cycles(sub, token, shares, start)
        if shares["workouts"]:
            q = urllib.parse.urlencode({"start": start, "limit": 10})
            for w in _get(f"{WHOOP}/developer/v2/activity/workout?{q}", token).get("records", []):
                _pull_workout(sub, token, shares, w["id"]); n += 1
        _pull_weight(sub, token, shares)
    except urllib.error.HTTPError as e:
        return f"http {e.code}"
    TABLE.update_item(Key={"PK": rec["PK"], "SK": "WHOOP"}, UpdateExpression="SET lastReconcileAt=:t",
                      ExpressionAttributeValues={":t": int(time.time())})
    return f"ok ({n} records)"

# ---------- webhook ----------
def _verify_sig(event):
    hdrs = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    sig, ts = hdrs.get("x-whoop-signature", ""), hdrs.get("x-whoop-signature-timestamp", "")
    raw = event.get("body") or ""
    if event.get("isBase64Encoded"): raw = base64.b64decode(raw).decode()
    calc = base64.b64encode(hmac.new(SECRET.encode(), (ts + raw).encode(), hashlib.sha256).digest()).decode()
    return hmac.compare_digest(calc, sig), raw

def _handle_webhook(ev):
    trace = ev.get("trace_id") or uuid.uuid4().hex
    # de-dup (WHOOP may deliver the same event more than once)
    try:
        TABLE.put_item(Item={"PK": f"WHOOPTRACE#{trace}", "SK": "TRACE", "itemType": "WHOOPTRACE",
                             "ttl": int(time.time()) + 86400},
                       ConditionExpression="attribute_not_exists(PK)")
    except TABLE.meta.client.exceptions.ConditionalCheckFailedException:
        print(f"dup webhook {trace}"); return
    uid = int(ev.get("user_id") or 0); etype = ev.get("type", ""); oid = str(ev.get("id") or "")
    r = TABLE.scan(FilterExpression=Attr("itemType").eq("WHOOP") & Attr("whoopUserId").eq(uid))
    recs = r.get("Items", [])
    if not recs:
        print(f"no GET FIT user for whoop user {uid}"); return
    for rec in recs:   # one WHOOP user per GET FIT account; loop is defensive
        sub = rec["PK"].replace("USER#", ""); shares = _shares(rec)
        token = _fresh_token(rec)
        if not token: continue
        try:
            if etype == "sleep.updated":
                _pull_sleep(sub, token, shares, oid)
            elif etype == "recovery.updated":       # v2: id is the sleep UUID
                _pull_recovery(sub, token, shares, sleep_id=oid)
            elif etype == "workout.updated":
                _pull_workout(sub, token, shares, oid)
            elif etype.endswith(".deleted"):
                print(f"ignoring {etype} {oid}")
            TABLE.update_item(Key={"PK": rec["PK"], "SK": "WHOOP"},
                UpdateExpression="SET lastEventAt=:t, lastEventType=:y",
                ExpressionAttributeValues={":t": int(time.time()), ":y": etype})
        except urllib.error.HTTPError as e:
            print(f"whoop fetch {etype} {oid} failed {e.code}: {e.read()[:200]}")

# ---------- handler ----------
def lambda_handler(event, context):
    # EventBridge daily reconcile
    if event.get("task") == "reconcile":
        out = {}
        for rec in TABLE.scan(FilterExpression=Attr("itemType").eq("WHOOP")).get("Items", []):
            out[rec["PK"]] = _reconcile_user(rec)
        print(f"reconcile: {out}")
        return _resp(200, {"reconciled": out})

    rk = event.get("routeKey", "")
    claims = (event.get("requestContext", {}).get("authorizer", {}).get("jwt", {}).get("claims", {}))
    sub = claims.get("sub")

    if rk == "POST /whoop/webhook":
        ok, raw = _verify_sig(event)
        if not ok:
            print("webhook signature mismatch"); return _resp(401, {"error": "bad signature"})
        try: ev = json.loads(raw or "{}")
        except ValueError: return _resp(200, {"ok": True})
        try: _handle_webhook(ev)
        except Exception as e: print(f"webhook processing error: {e}")
        return _resp(200, {"ok": True})

    if rk == "GET /whoop/connect":
        if not sub: return _resp(401, {"error": "auth required"})
        state = uuid.uuid4().hex
        TABLE.put_item(Item={"PK": f"WHOOPSTATE#{state}", "SK": "STATE", "itemType": "WHOOPSTATE",
                             "sub": sub, "expires": int(time.time()) + 600})
        url = (f"{WHOOP}/oauth/oauth2/auth?client_id={CID}"
               f"&redirect_uri={urllib.parse.quote(API_BASE + '/whoop/callback', safe='')}"
               f"&response_type=code&scope={urllib.parse.quote(SCOPES)}&state={state}")
        return _resp(200, {"authorizeUrl": url})

    if rk == "GET /whoop/callback":
        q = event.get("queryStringParameters") or {}
        state, code = q.get("state"), q.get("code")
        if q.get("error"): return _html(200, "WHOOP connection was cancelled.")
        if not state or not code: return _html(400, "Missing parameters.")
        st = TABLE.get_item(Key={"PK": f"WHOOPSTATE#{state}", "SK": "STATE"}).get("Item")
        if not st or int(st.get("expires", 0)) < time.time():
            return _html(400, "This connection link expired \u2014 try again from the app.")
        TABLE.delete_item(Key={"PK": f"WHOOPSTATE#{state}", "SK": "STATE"})
        try:
            tok = _post_form(f"{WHOOP}/oauth/oauth2/token", {
                "client_id": CID, "client_secret": SECRET, "code": code,
                "grant_type": "authorization_code", "redirect_uri": API_BASE + "/whoop/callback"})
        except urllib.error.HTTPError as e:
            print(f"whoop token exchange failed {e.code}: {e.read()[:300]}")
            return _html(502, "WHOOP connection failed \u2014 try again.")
        if "access_token" not in tok:
            print(f"whoop token exchange failed: {tok}"); return _html(502, "WHOOP connection failed \u2014 try again.")
        prof = {}
        try: prof = _get(f"{WHOOP}/developer/v2/user/profile/basic", tok["access_token"])
        except Exception as e: print(f"profile fetch failed: {e}")
        existing = TABLE.get_item(Key={"PK": f"USER#{st['sub']}", "SK": "WHOOP"}).get("Item") or {}
        TABLE.put_item(Item={"PK": f"USER#{st['sub']}", "SK": "WHOOP", "itemType": "WHOOP",
            "whoopUserId": int(prof.get("user_id") or 0),
            "athleteName": f"{prof.get('first_name','')} {prof.get('last_name','')}".strip(),
            "accessToken": tok["access_token"], "refreshToken": tok.get("refresh_token", ""),
            "expiresAt": int(time.time()) + int(tok.get("expires_in", 3600)),
            "scopes": tok.get("scope", SCOPES),
            "shares": existing.get("shares") or DEFAULT_SHARES,
            "connectedAt": int(time.time())})
        # first pull right away so the Today screen isn't empty
        try:
            rec = TABLE.get_item(Key={"PK": f"USER#{st['sub']}", "SK": "WHOOP"}).get("Item")
            print("initial pull:", _reconcile_user(rec))
        except Exception as e: print(f"initial pull failed: {e}")
        return _html(200, "WHOOP connected \u2713")

    if rk == "GET /whoop/status":
        if not sub: return _resp(401, {"error": "auth required"})
        it = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "WHOOP"}).get("Item")
        if not it: return _resp(200, {"connected": False, "shares": DEFAULT_SHARES})
        q = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") & Key("SK").begins_with("WHOOPDAY#"),
                        ScanIndexForward=False, Limit=1)
        latest = _filter_day((q.get("Items") or [None])[0], _shares(it))
        return _resp(200, {"connected": True, "athleteName": it.get("athleteName", ""),
                           "since": it.get("connectedAt"), "shares": _shares(it),
                           "lastEventAt": it.get("lastEventAt"), "latest": latest})

    if rk == "POST /whoop/settings":
        if not sub: return _resp(401, {"error": "auth required"})
        b = _body(event); sh = b.get("shares") or {}
        cur = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "WHOOP"}).get("Item")
        if not cur: return _resp(404, {"error": "not connected"})
        old = _shares(cur)
        new = dict(old); new.update({k: bool(sh[k]) for k in DEFAULT_SHARES if k in sh})
        expr, vals = "SET shares=:s", {":s": new}
        if new["coach"] and not old["coach"]:
            expr += ", coachShareAt=:t REMOVE coachShareRevokedAt"; vals[":t"] = int(time.time())
        elif old["coach"] and not new["coach"]:
            expr += ", coachShareRevokedAt=:t"; vals[":t"] = int(time.time())
        TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": "WHOOP"},
            UpdateExpression=expr, ExpressionAttributeValues=vals)
        return _resp(200, {"ok": True, "shares": new})

    if rk == "GET /whoop/today":
        if not sub: return _resp(401, {"error": "auth required"})
        it = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "WHOOP"}).get("Item")
        if not it: return _resp(200, {"days": []})   # disconnected: nothing to show
        sh = _shares(it)
        q = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") & Key("SK").begins_with("WHOOPDAY#"),
                        ScanIndexForward=False, Limit=7)
        return _resp(200, {"days": [_filter_day(d, sh) for d in q.get("Items", [])]})

    if rk == "POST /whoop/disconnect":
        if not sub: return _resp(401, {"error": "auth required"})
        it = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "WHOOP"}).get("Item")
        if it:
            try: _delete(f"{WHOOP}/developer/v2/user/access", it.get("accessToken", ""))
            except Exception as e: print(f"revoke failed (continuing): {e}")
            TABLE.delete_item(Key={"PK": f"USER#{sub}", "SK": "WHOOP"})
        return _resp(200, {"ok": True})

    # ---------- coach views (Cognito group "coaches"); athlete must have shares.coach on ----------
    if rk.startswith("GET /whoop/coach/"):
        if not sub: return _resp(401, {"error": "auth required"})
        if "coaches" not in str(claims.get("cognito:groups", "")): return _resp(403, {"error": "coaches only"})
        q = event.get("queryStringParameters") or {}
        if rk == "GET /whoop/coach/summary":
            out = []
            for it in TABLE.scan(FilterExpression=Attr("itemType").eq("WHOOP") & Attr("shares.coach").eq(True)).get("Items", []):
                asub = it["PK"].replace("USER#", ""); sh = _shares(it)
                d = TABLE.query(KeyConditionExpression=Key("PK").eq(it["PK"]) & Key("SK").begins_with("WHOOPDAY#"),
                                ScanIndexForward=False, Limit=2).get("Items", [])
                out.append({"sub": asub, "athleteName": it.get("athleteName", ""), "shares": sh,
                            "coachShareAt": it.get("coachShareAt"), "days": [_filter_day(x, sh) for x in d]})
            return _resp(200, {"athletes": out})
        asub = (event.get("pathParameters") or {}).get("sub", "")
        it = TABLE.get_item(Key={"PK": f"USER#{asub}", "SK": "WHOOP"}).get("Item")
        if not it: return _resp(200, {"shared": False, "connected": False, "days": []})
        sh = _shares(it)
        if not sh["coach"]: return _resp(200, {"shared": False, "connected": True, "days": []})
        try: n = max(1, min(int(q.get("days", 14)), 60))
        except ValueError: n = 14
        d = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{asub}") & Key("SK").begins_with("WHOOPDAY#"),
                        ScanIndexForward=False, Limit=n).get("Items", [])
        return _resp(200, {"shared": True, "connected": True, "athleteName": it.get("athleteName", ""),
                           "shares": sh, "coachShareAt": it.get("coachShareAt"), "days": [_filter_day(x, sh) for x in d]})

    return _resp(404, {"error": f"no route {rk}"})
