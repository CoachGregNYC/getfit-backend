import json, os, time, uuid, urllib.request, urllib.parse
import boto3
from boto3.dynamodb.conditions import Key, Attr

TABLE = boto3.resource("dynamodb").Table("GetFit")
CID = os.environ["STRAVA_CLIENT_ID"]
SECRET = os.environ["STRAVA_CLIENT_SECRET"]
VERIFY = os.environ.get("STRAVA_VERIFY_TOKEN", "")
API_BASE = "https://tpvbxdx648.execute-api.us-east-1.amazonaws.com"
SPORT = {"Run": "run", "VirtualRun": "run", "TrailRun": "run",
         "Swim": "swim", "Ride": "bike", "VirtualRide": "bike", "GravelRide": "bike", "MountainBikeRide": "bike",
         "Rowing": "row", "VirtualRow": "row",
         "WeightTraining": "strength", "Workout": "conditioning",
         "Elliptical": "conditioning", "HighIntensityIntervalTraining": "conditioning", "Crossfit": "conditioning",
         "StairStepper": "conditioning"}

# ---------- v5.11 (2026-12-30): Health-vs-Health overlap dedupe (WHOOP double-writes, Watch + WHOOP on one session) ----------
# ---------- v5.10 (2026-12-28): GET /health/connection (restore after sign-in) ----------
# ---------- v5.9 (2026-12-28): results[] per activity on POST /health/activities ----------
# ---------- v5.8 (2026-12-23): overlap-based Strava/Health dedupe, both directions ----------
# ---------- v5.7 (2026-12-22): Apple Health workouts as a source (POST /health/activities) ----------
# ---------- v5.5 offers: "Add to calendar from Strava" ----------
OFFER_LABELS = {"HighIntensityIntervalTraining": "HIIT", "Crossfit": "CrossFit", "EBikeRide": "E-Bike Ride",
                "EMountainBikeRide": "E-Mountain Bike Ride", "WeightTraining": "Weight Training"}
OFFER_FROM_STYPE = {"run": "Run", "tempo": "Run", "timeTrial": "Run", "swim": "Swim", "bike": "Ride",
                    "row": "Rowing", "strength": "WeightTraining", "conditioning": "Workout"}
OFFER_FIELDS = ("activityId", "date", "name", "label", "sportType", "sessionType", "distanceMeters",
                "movingTimeSeconds", "startLocal", "averageHeartRate", "calories", "source", "sourceName")
OFFER_DAYS = 14

def _sport_label(raw):
    """Strava's sport name as the athlete should read it: RockClimbing -> Rock Climbing."""
    raw = str(raw or "Activity")
    if raw in OFFER_LABELS: return OFFER_LABELS[raw]
    out = ""
    for i, ch in enumerate(raw):
        if i and ch.isupper() and raw[i - 1].islower(): out += " "
        out += ch
    return out[:40] or "Activity"

def _iso_now():
    return time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime())

def _cond_failed(e):
    return "ConditionalCheckFailed" in (type(e).__name__ + " " + str(e))

def _offer_account(recs, date):
    rec = recs[0]
    if len(recs) > 1:
        with_sched = [x for x in recs if _has_schedule_near(x["PK"].replace("USER#", ""), date)]
        if with_sched: rec = with_sched[0]
    return rec["PK"].replace("USER#", "")

# v5.6 (2026-12-19): attach guards (no displacement, no sport mismatch, no logged target),
#   POST /strava/offers/reopen (undo an Add), and _offer_put skips activities already on a session.
_OFFER_COMPAT = {
    "run": {"run", "tempo", "timeTrial", "intervals"},
    "swim": {"swim"}, "bike": {"bike"}, "row": {"row"},
    "strength": {"strength", "conditioning"}, "conditioning": {"strength", "conditioning"},
}

def _offer_compatible(offer_stype, session_stype):
    """True when an offer of this session type may be attached to a session of that type."""
    return str(session_stype or "") in _OFFER_COMPAT.get(str(offer_stype or "other"), set())

def _activity_on_session(sub, aid, date):
    """True when a SCHED row on date (or the day either side) already carries this Strava activity."""
    try:
        aid = int(aid or 0)
        if not aid: return False
        for d in (date, _shift(date, -1), _shift(date, 1)):
            q = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") & Key("SK").begins_with(f"SCHED#{d}"))
            for s in q.get("Items", []):
                try:
                    if int(s.get("stravaActivityId") or 0) == aid: return True
                except Exception:
                    pass
    except Exception as e:
        print(f"_activity_on_session failed: {e}")
    return False

def _offer_put(sub, act, stype, reason, force=False):
    """Save an activity as an offer. Never raises: a failed offer must not break matching."""
    try:
        aid = int(act.get("id") or 0)
        date = str(act.get("start_date_local") or "")[:10]
        secs = int(act.get("moving_time") or 0)
        if not aid or not date or secs <= 0: return False
        if not force and _activity_on_session(sub, aid, date):   # v5.6
            print(f"offer skipped: {aid} already on a session near {date} sub {sub}"); return False
        sport = str(act.get("sport_type") or act.get("type") or "")[:60]
        item = {"PK": f"USER#{sub}", "SK": f"STRAVAACT#{date}#{aid}", "itemType": "STRAVAACT",
                "activityId": aid, "date": date, "status": "offered",
                "name": str(act.get("name") or "")[:120], "label": _sport_label(sport),
                "sportType": sport, "sessionType": stype or "other",
                "distanceMeters": int(act.get("distance") or 0), "movingTimeSeconds": secs,
                "startLocal": str(act.get("start_date_local") or ""),
                "reason": str(reason or "")[:200], "createdAt": int(time.time()),
                "source": str(act.get("_source") or "strava"), "sourceName": str(act.get("_sourceName") or "Strava")[:40]}
        if act.get("_laps"):   # v5.7: Health offers keep their laps so Attach needs no Strava fetch
            item["laps"] = [{"moving_time": int(l.get("moving_time") or 0), "distance": int(l.get("distance") or 0)}
                            for l in act["_laps"][:40]]
        if act.get("average_heartrate"): item["averageHeartRate"] = int(round(float(act["average_heartrate"])))
        if act.get("calories"): item["calories"] = int(round(float(act["calories"])))
        if force:
            TABLE.put_item(Item=item)
        else:
            TABLE.put_item(Item=item, ConditionExpression="attribute_not_exists(PK)")
        print(f"offer saved: {item['SK']} ({item['label']}, {secs}s) sub {sub}: {reason}")
        return True
    except Exception as e:
        if not _cond_failed(e): print(f"offer write failed for sub {sub}: {e}")
        return False

def _offer_from_suggestion(sub, sug, stype):
    """A suggestion taken off a session goes back to the athlete as an offer."""
    st = "run" if stype in ("tempo", "timeTrial") else (stype if stype in OFFER_FROM_STYPE else "other")
    return _offer_put(sub, {"id": sug.get("activityId"), "name": sug.get("name"),
                            "distance": sug.get("distanceMeters"), "moving_time": sug.get("movingTimeSeconds"),
                            "start_date_local": sug.get("startLocal"),
                            "sport_type": OFFER_FROM_STYPE.get(str(stype), "Workout"),
                            "_source": sug.get("source"), "_sourceName": sug.get("sourceName"),
                            "_laps": ([{"moving_time": l.get("seconds"), "distance": l.get("distanceMeters")}
                                       for l in (sug.get("laps") or [])] if sug.get("source") == "health" else None)},
                      st, "released from a session", force=True)

def _health_session_for(sub, aid, date):
    """v5.9: the SCHED row on date (or the day either side) that carries this activity, or None."""
    try:
        aid = int(aid or 0)
        if not aid: return None
        for d in (date, _shift(date, -1), _shift(date, 1)):
            q = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") & Key("SK").begins_with(f"SCHED#{d}"))
            for s in q.get("Items", []):
                try:
                    if int(s.get("stravaActivityId") or 0) == aid: return s
                except Exception:
                    pass
    except Exception as e:
        print(f"_health_session_for failed: {e}")
    return None


def _hres(a, outcome, date, s=None, reason=None):
    """v5.9: one results[] entry for the app."""
    r = {"externalId": (a.get("externalId") if isinstance(a, dict) else None), "outcome": outcome, "dayKey": str(date or "")[:10]}
    if reason: r["reason"] = reason
    if s:
        sk = str(s.get("SK") or "")
        parts = sk.split("#")
        r["sessionSk"] = sk
        r["sessionId"] = str(s.get("id") or s.get("sessionId") or (parts[2] if len(parts) > 2 else sk))
        r["sessionTitle"] = str(s.get("title") or s.get("name") or "")[:80]
        if len(parts) > 1 and parts[1]: r["dayKey"] = parts[1][:10]
    return r


def _offer_get(sub, activity_id, date=None):
    try: aid = int(activity_id)
    except Exception: return None
    if date:
        return TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": f"STRAVAACT#{str(date)[:10]}#{aid}"}).get("Item")
    kw = {"KeyConditionExpression": Key("PK").eq(f"USER#{sub}") & Key("SK").begins_with("STRAVAACT#")}
    while True:
        q = TABLE.query(**kw)
        for it in q.get("Items", []):
            if int(it.get("activityId") or 0) == aid: return it
        if "LastEvaluatedKey" not in q: return None
        kw["ExclusiveStartKey"] = q["LastEvaluatedKey"]

def _offer_claim(o, status, session_sk=None):
    """Move an offer from 'offered' to another status exactly once. False if someone got there first."""
    names = {"#s": "status"}; vals = {":n": status, ":o": "offered", ":t": int(time.time())}
    expr = "SET #s = :n, actedAt = :t"
    if session_sk:
        expr += ", sessionSK = :k"; vals[":k"] = session_sk
    try:
        TABLE.update_item(Key={"PK": o["PK"], "SK": o["SK"]}, UpdateExpression=expr,
                          ConditionExpression="#s = :o", ExpressionAttributeNames=names,
                          ExpressionAttributeValues=vals)
        return True
    except Exception as e:
        if _cond_failed(e): return False
        raise

def _clock(secs):
    secs = int(secs or 0); h, r = divmod(secs, 3600); m, s = divmod(r, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"

def _offer_summary(o):
    parts = [str(o.get("label") or "Activity")]
    dist = int(o.get("distanceMeters") or 0)
    if dist > 0: parts.append(f"{dist / 1609.344:.1f}mi")
    parts.append(_clock(o.get("movingTimeSeconds")))
    return " ".join(parts)

def _offer_public(o):
    return {k: o[k] for k in OFFER_FIELDS if k in o}

def _my_workouts_enrollment(sub, date):
    r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") & Key("SK").begins_with("ENROLLMENT#"))
    for e in r.get("Items", []):
        if e.get("planId") == "my-workouts" and e.get("status") == "active": return e["enrollmentId"]
    eid = str(uuid.uuid4())
    TABLE.put_item(Item={"PK": f"USER#{sub}", "SK": f"ENROLLMENT#{eid}", "itemType": "ENROLLMENT",
                         "enrollmentId": eid, "planId": "my-workouts", "planTitle": "My Workouts",
                         "startDate": date, "status": "active", "coachManaged": False, "createdAt": _iso_now()})
    return eid

def _offer_add(sub, o):
    """Athlete tapped Add: the offer becomes a completed My Workouts session."""
    date = str(o["date"]); raw = _offer_summary(o)
    sk = f"SCHED#{date}#{uuid.uuid4()}"
    if not _offer_claim(o, "added", sk):
        cur = TABLE.get_item(Key={"PK": o["PK"], "SK": o["SK"]}).get("Item") or {}
        if cur.get("status") != "added" or not cur.get("sessionSK"):
            return 409, {"error": f"this activity was already {cur.get('status', 'handled')}"}
        sk = cur["sessionSK"]
        if TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": sk}).get("Item"):
            return 200, {"ok": True, "already": True, "sk": sk, "date": date}
        # claimed on an earlier try that never wrote the session: finish the job under the same key
    eid = _my_workouts_enrollment(sub, date)
    result = raw
    if o.get("averageHeartRate"): result += f" \u00b7 avg HR {int(o['averageHeartRate'])}"
    if o.get("calories"): result += f" \u00b7 {int(o['calories'])} cal"
    title = (str(o.get("name") or "").strip() or str(o.get("label") or "Activity"))[:60]
    st = str(o.get("sessionType") or "other")
    TABLE.put_item(Item={"PK": f"USER#{sub}", "SK": sk, "itemType": "SCHED", "enrollmentId": eid,
                         "planId": "my-workouts", "planTitle": "My Workouts", "scheduledDate": date,
                         "title": title, "coachTitle": f"Strava add \u00b7 {date}", "sessionType": st,
                         "activityLabel": str(o.get("label") or "Activity"), "rawText": raw,
                         "prescriptions": [], "coachManaged": False, "logStatus": "complete",
                         "loggedAt": _iso_now(), "logResultText": result,
                         "logTimeSeconds": int(o.get("movingTimeSeconds") or 0),
                         "source": "strava-add", "stravaActivityId": int(o["activityId"])})
    print(f"offer added: {o['SK']} -> {sk} sub {sub}")
    return 200, {"ok": True, "sk": sk, "date": date, "title": title, "sessionType": st,
                 "activityLabel": str(o.get("label") or "Activity")}

def _offer_attach(sub, o, session_sk):
    """Athlete picked a session: the activity becomes an ordinary suggestion on it (still needs Save)."""
    s = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": session_sk}).get("Item")
    if not s: return 404, {"error": "session not found"}
    if s.get("source") == "strava-add": return 400, {"error": "that entry already came from Strava"}
    # v5.6 guards: never displace an activity, never attach onto a logged session, sports must fit
    if s.get("stravaSuggestion") or int(s.get("stravaActivityId") or 0):
        return 409, {"error": "that workout already has a Strava activity \u2014 release it first", "reason": "occupied"}
    if s.get("logStatus") in ("complete", "missed"):
        return 409, {"error": "that workout is already logged", "reason": "logged"}
    if not _offer_compatible(o.get("sessionType"), s.get("sessionType")):
        return 409, {"error": f"a {o.get('label') or o.get('sessionType') or 'activity'} can't be attached to a {s.get('sessionType') or 'that'} workout", "reason": "sport"}
    if not _offer_claim(o, "attached", session_sk):
        return 409, {"error": "this activity was already handled"}
    laps = []
    if o.get("laps"):                          # v5.7: Health offers carry their laps
        laps = o["laps"]
    else:
        try:
            rec = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "STRAVA"}).get("Item")
            token = _fresh_token(rec) if rec else None
            if token: laps = _get(f"https://www.strava.com/api/v3/activities/{int(o['activityId'])}/laps", token)
        except Exception as e:
            print(f"attach: laps fetch failed: {e}")
    if not isinstance(laps, list): laps = []
    cur = s.get("stravaSuggestion") or {}
    try: cur_id = int(cur.get("activityId") or 0)
    except Exception: cur_id = 0
    if cur_id and cur_id != int(o["activityId"]):
        _offer_from_suggestion(sub, cur, s.get("sessionType"))
    sug = {"activityId": int(o["activityId"]), "name": str(o.get("name") or "")[:120],
           "distanceMeters": int(o.get("distanceMeters") or 0),
           "movingTimeSeconds": int(o.get("movingTimeSeconds") or 0),
           "startLocal": str(o.get("startLocal") or ""),
           "laps": [{"order": i + 1, "seconds": int(l.get("moving_time") or l.get("elapsed_time") or 0),
                     "distanceMeters": int(l.get("distance") or 0)} for i, l in enumerate(laps[:40])],
           "fetchedAt": int(time.time())}
    if o.get("source"): sug["source"] = str(o["source"]); sug["sourceName"] = str(o.get("sourceName") or "")[:40]   # v5.7
    TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": session_sk},
                      UpdateExpression="SET stravaSuggestion=:s, stravaActivityId=:a",
                      ExpressionAttributeValues={":s": sug, ":a": int(o["activityId"])})
    print(f"offer attached: {o['SK']} -> {session_sk} ({len(sug['laps'])} laps) sub {sub}")
    return 200, {"ok": True, "sessionSK": session_sk, "laps": len(sug["laps"])}

def offer_backfill(days=3, only_sub=None):
    """Manual task: offer recent Strava activities that are not on any session and have no offer row."""
    recs = _scan_all(FilterExpression=Attr("itemType").eq("STRAVA"))
    if only_sub: recs = [r for r in recs if r["PK"] == f"USER#{only_sub}"]
    made = 0; looked = 0
    for rec in recs:
        sub = rec["PK"].replace("USER#", "")
        token = _fresh_token(rec)
        if not token: continue
        after = int(time.time()) - int(days) * 86400
        try:
            acts = _get(f"https://www.strava.com/api/v3/athlete/activities?after={after}&per_page=50", token)
        except Exception as e:
            print(f"offerBackfill: list failed for {rec['PK']}: {e}"); continue
        if not isinstance(acts, list): continue
        for a in acts:
            looked += 1
            aid = int(a.get("id") or 0); date = str(a.get("start_date_local") or "")[:10]
            if not aid or not date: continue
            if _offer_get(sub, aid, date): continue
            on_session = False
            for d in (date, _shift(date, -1), _shift(date, 1)):
                q = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") &
                                Key("SK").begins_with(f"SCHED#{d}"))
                for s in q.get("Items", []):
                    try:
                        if int(s.get("stravaActivityId") or 0) == aid: on_session = True
                    except Exception: pass
            if on_session: continue
            stype = SPORT.get(a.get("type") or a.get("sport_type", "")) or "other"
            if _offer_put(sub, a, stype, "backfill"): made += 1
    print(f"offerBackfill: {len(recs)} athlete(s), {looked} activit(ies) checked, {made} offer(s) saved")
    return {"athletes": len(recs), "checked": looked, "offers": made}

def _scan_all(**kw):
    """v5.1: full-table scans must paginate — a single page (1 MB) silently drops
    linked athletes whose rows land past page one (that is how Rusty got zero matches)."""
    items = []; resp = TABLE.scan(**kw); items += resp.get("Items", [])
    while "LastEvaluatedKey" in resp:
        resp = TABLE.scan(ExclusiveStartKey=resp["LastEvaluatedKey"], **kw); items += resp.get("Items", [])
    return items

def _by_strava_athlete(owner_id):
    """v5.3: linked GET FIT accounts for one Strava athlete via GSI2 (stravaAthleteId) — no table scan."""
    try:
        r = TABLE.query(IndexName="GSI2", KeyConditionExpression=Key("stravaAthleteId").eq(int(owner_id)))
        return [i for i in r.get("Items", []) if i.get("itemType") == "STRAVA"]
    except Exception as e:
        print(f"GSI2 query failed ({e}); falling back to scan")
        return _scan_all(FilterExpression=Attr("itemType").eq("STRAVA") & Attr("stravaAthleteId").eq(int(owner_id)))

from decimal import Decimal
def _json_default(o):
    if isinstance(o, Decimal):
        return int(o) if o % 1 == 0 else float(o)
    raise TypeError(f"not serializable: {type(o).__name__}")

def _resp(code, body, headers=None):
    h = {"Content-Type": "application/json"}
    if headers: h.update(headers)
    return {"statusCode": code, "headers": h, "body": json.dumps(body, default=_json_default)}

def _html(code, text):
    return {"statusCode": code, "headers": {"Content-Type": "text/html"},
            "body": f"<html><body style='font-family:-apple-system;text-align:center;padding-top:80px'><h2>{text}</h2><p>You can return to the GET FIT app.</p></body></html>"}

def _post(url, data):
    req = urllib.request.Request(url, data=urllib.parse.urlencode(data).encode(), method="POST")
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())

def _get(url, token):
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())

def _fresh_token(rec):
    if int(rec.get("expiresAt", 0)) > time.time() + 60:
        return rec["accessToken"]
    tok = _post("https://www.strava.com/oauth/token", {
        "client_id": CID, "client_secret": SECRET,
        "grant_type": "refresh_token", "refresh_token": rec["refreshToken"]})
    if "access_token" not in tok:
        print(f"refresh failed: {tok}"); return None
    TABLE.update_item(Key={"PK": rec["PK"], "SK": "STRAVA"},
        UpdateExpression="SET accessToken=:a, refreshToken=:r, expiresAt=:e",
        ExpressionAttributeValues={":a": tok["access_token"],
            ":r": tok["refresh_token"], ":e": int(tok["expires_at"])})
    return tok["access_token"]

# v5.5 (2026-12-19): "Add to calendar from Strava". Activities with no session, and sports with no
#   GET FIT type (yoga, climbing), are kept as offers (STRAVAACT rows) instead of being dropped.
#   Routes: GET /strava/offers, POST /strava/offers/add|attach|dismiss, POST /strava/suggestion/release.
#   Sessions created by Add (source "strava-add") are never match candidates. Task: offerBackfill.
# v5.4 (2026-12-06): a second, shorter activity no longer replaces a longer one already attached to
#   the session (a 4-minute restart was overwriting the real long run). Longest moving time wins;
#   a tie keeps the first. Also fixes a NameError on the multi-account log line.
# v5.2 (2026-11-07): same-day session wins even if already logged (no sliding to adjacent days).
# v5.1 (2026-11-07): paginated scans (root cause of Rusty's zero matches) + more sport mappings.
# v5 (2026-11-07): hourly reconcile + backfill + webhook logging + deauth (see below).
# v4 (2026-09-19): account selection + smarter matching.
#  - One Strava athlete may be linked to several GET FIT accounts (e.g. a coached
#    account and a stray Apple-ID self-signup). Prefer the account that actually
#    has a schedule around the activity date instead of scan order.
#  - 2+ same-type sessions on the day (athlete on several plans): drop "My Workouts"
#    if a plan session exists, then pick the first by SK. Never drop the activity.
#  - 0 sessions on the day: look at the day before/after (late uploads, timezones);
#    use it only if exactly one candidate turns up there.
#  - lastUnmatched now records a reason; matches record lastMatched.
def _cands(sub, date, stype, include_logged=False):
    q = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") &
                    Key("SK").begins_with(f"SCHED#{date}"))
    _items = q.get("Items", [])
    _items = [s for s in _items if s.get("source") != "strava-add"]   # v5.5: entries added from Strava are never candidates
    out = [s for s in _items if s.get("sessionType") == stype]
    if not out and stype == "run":  # stravafix-v1-runfamily: tempo and time-trial sessions are runs
        out = [s for s in _items if s.get("sessionType") in ("tempo", "timeTrial")]
    unlogged = [s for s in out if s.get("logStatus") not in ("complete", "missed")]
    # v5.2: prefer unlogged, but a same-day session that is already logged is still
    # the right home for the activity (never slide to an adjacent day past it).
    return unlogged or (out if include_logged else [])

def _shift(date, days):
    import datetime as _d
    return (_d.date.fromisoformat(date) + _d.timedelta(days=days)).isoformat()

def _has_schedule_near(sub, date):
    for d in (date, _shift(date, -1), _shift(date, 1)):
        q = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") &
                        Key("SK").begins_with(f"SCHED#{d}"), Limit=1)
        if q.get("Items"): return True
    return False

# v5 (2026-11-07): the webhook is no longer the only path.
#  - reconcile(): hourly EventBridge task pulls each connected athlete's recent
#    activities from Strava and runs the same matcher (webhook fan-out proved
#    unreliable per athlete: Rusty received zero events in two months while
#    Greg's arrived daily).
#  - backfill on connect (last 14 days) so a new link shows results immediately.
#  - every webhook hit is logged and stamps lastEventAt/lastEventType on the row.
#  - athlete deauthorize events delete the row so /strava/status stops lying.
#  - seenActivityIds (last 100) on the row prevents double-processing.
BACKFILL_DAYS = 14

def _seen(rec):
    return set(int(x) for x in (rec.get("seenActivityIds") or []))

def _mark_seen(rec, activity_id):
    ids = [int(x) for x in (rec.get("seenActivityIds") or [])]
    if int(activity_id) in ids: return
    ids = (ids + [int(activity_id)])[-100:]
    TABLE.update_item(Key={"PK": rec["PK"], "SK": rec.get("SK") or "STRAVA"},   # v5.7: HEALTH row too
        UpdateExpression="SET seenActivityIds=:i, lastReconcileAt=:t",
        ExpressionAttributeValues={":i": ids, ":t": int(time.time())})
    rec["seenActivityIds"] = ids

def _handle_activity(owner_id, activity_id):
    recs = _by_strava_athlete(owner_id)   # v5.3 GSI2
    if not recs:
        print(f"no connected user for strava athlete {owner_id}"); return
    # need the activity date before we can pick an account; use the first rec's token
    token = _fresh_token(recs[0])
    if not token and len(recs) > 1: token = _fresh_token(recs[1])
    if not token: return
    act = _get(f"https://www.strava.com/api/v3/activities/{activity_id}", token)
    _match_activity(recs, token, act, source="webhook")

# ---------- v5.7 Apple Health workouts as a source ----------
import hashlib as _hashlib

def _health_id(external_id):
    """Stable 48-bit integer for a HealthKit UUID, above Strava's id range, so int-keyed paths work unchanged."""
    s = str(external_id or "").strip().lower()
    if not s: return 0
    return (1 << 47) | int(_hashlib.sha1(s.encode()).hexdigest()[:12], 16) & ((1 << 47) - 1)

def _parse_local(s):
    import datetime as _d
    s = str(s or "")[:19]
    try: return _d.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S")
    except Exception: return None

def _health_duplicate(sub, date, stype, start_local, window=180):
    """True when a Strava row (offer or suggestion on a session) of the same family starts within `window` s."""
    t = _parse_local(start_local)
    if not t: return False
    fam = {"run": {"run", "tempo", "timeTrial", "intervals"}}.get(stype, {stype})
    pk = Key("PK").eq(f"USER#{sub}")
    for it in TABLE.query(KeyConditionExpression=pk & Key("SK").begins_with(f"STRAVAACT#{date}#")).get("Items", []):
        if str(it.get("source") or "strava") == "health": continue
        u = _parse_local(it.get("startLocal"))
        if u and abs((u - t).total_seconds()) <= window and str(it.get("sessionType")) in fam | {"other"}: return True
    for s in TABLE.query(KeyConditionExpression=pk & Key("SK").begins_with(f"SCHED#{date}")).get("Items", []):
        sg = s.get("stravaSuggestion") or {}
        if str(sg.get("source") or "strava") == "health": continue
        u = _parse_local(sg.get("startLocal"))
        if u and abs((u - t).total_seconds()) <= window: return True
    return False

def _overlap_duplicate(sub, date, stype, start_local, secs, against):
    """v5.8: a row from source `against` ("strava"|"health") on this day, same family, whose time range
    overlaps this one by >= 50% of the shorter. Returns {"kind": "offer"|"suggestion", "sk", "activityId",
    "status"} or None."""
    t0 = _parse_local(start_local)
    if not t0 or int(secs or 0) <= 0: return None
    t1 = t0 + __import__("datetime").timedelta(seconds=int(secs))
    fam = {"run": {"run", "tempo", "timeTrial", "intervals"}}.get(stype, {stype}) | {"other"}
    def ov(u0, usecs):
        if not u0 or int(usecs or 0) <= 0: return False
        u1 = u0 + __import__("datetime").timedelta(seconds=int(usecs))
        inter = (min(t1, u1) - max(t0, u0)).total_seconds()
        return inter >= 0.5 * min(int(secs), int(usecs))
    pk = Key("PK").eq(f"USER#{sub}")
    for it in TABLE.query(KeyConditionExpression=pk & Key("SK").begins_with(f"STRAVAACT#{date}#")).get("Items", []):
        if str(it.get("source") or "strava") != against: continue
        if str(it.get("sessionType")) not in fam: continue
        if ov(_parse_local(it.get("startLocal")), it.get("movingTimeSeconds")):
            return {"kind": "offer", "sk": it["SK"], "activityId": int(it.get("activityId") or 0), "status": it.get("status")}
    for s in TABLE.query(KeyConditionExpression=pk & Key("SK").begins_with(f"SCHED#{date}")).get("Items", []):
        sg = s.get("stravaSuggestion") or {}
        if not sg or str(sg.get("source") or "strava") != against: continue
        if ov(_parse_local(sg.get("startLocal")), sg.get("movingTimeSeconds")):
            return {"kind": "suggestion", "sk": s["SK"], "activityId": int(sg.get("activityId") or 0), "status": s.get("logStatus")}
    return None

def _health_rec(sub, create=True):
    it = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "HEALTH"}).get("Item")
    if it or not create: return it
    it = {"PK": f"USER#{sub}", "SK": "HEALTH", "itemType": "HEALTH", "connectedAt": int(time.time()), "seenActivityIds": []}
    TABLE.put_item(Item=it); return it

def _health_to_act(a):
    """App's Health activity -> the Strava-shaped dict the matcher and _offer_put already understand."""
    hid = _health_id(a.get("externalId"))
    start = str(a.get("startLocal") or "")
    secs = int(a.get("durationSeconds") or 0)
    if not hid or not start or secs <= 0: return None
    stype = str(a.get("sessionType") or "other")
    if stype not in OFFER_FROM_STYPE: stype = "other"
    sport = OFFER_FROM_STYPE[stype] if stype != "other" else (str(a.get("activityType") or "Other")[:40] or "Other")
    laps = [{"moving_time": int(l.get("seconds") or 0), "elapsed_time": int(l.get("seconds") or 0),
             "distance": int(l.get("distanceMeters") or 0)} for l in (a.get("laps") or [])[:40]]
    act = {"id": hid, "name": str(a.get("label") or a.get("activityType") or "Workout")[:120],
           "distance": int(a.get("distanceMeters") or 0), "moving_time": secs, "start_date_local": start,
           "type": sport, "sport_type": sport, "_source": "health",
           "_sourceName": str(a.get("sourceName") or "Apple Health")[:40], "_laps": laps}
    if a.get("averageHeartRate"): act["average_heartrate"] = a["averageHeartRate"]
    if a.get("calories"): act["calories"] = a["calories"]
    return act, stype

def _match_activity(recs, token, act, source="webhook"):
    activity_id = act.get("id")
    stype = SPORT.get(act.get("type") or act.get("sport_type", ""))
    if not stype:
        print(f"unmapped sport {act.get('type') or act.get('sport_type')} ({source}) for {recs[0]['PK']}")
        _mark_seen(recs[0], activity_id)
        _d0 = str(act.get("start_date_local") or "")[:10]   # v5.5: offer it instead of dropping it
        if _d0: _offer_put(_offer_account(recs, _d0), act, "other", "sport has no session type")
        return
    date = (act.get("start_date_local") or "")[:10]
    if not date: return
    # pick the account: the one with a schedule near this date, else scan order
    rec = recs[0]
    if len(recs) > 1:
        subs = [x["PK"].replace("USER#", "") for x in recs]
        with_sched = [x for x in recs if _has_schedule_near(x["PK"].replace("USER#", ""), date)]
        if with_sched: rec = with_sched[0]
        print(f"strava athlete {(act.get('athlete') or {}).get('id')} linked to {len(recs)} accounts {subs}; using {rec['PK']}")   # v5.4
    sub = rec["PK"].replace("USER#", "")
    if source != "health":   # v5.8: the same workout may already be here from Apple Health
        _hd = _overlap_duplicate(sub, date, stype, act.get("start_date_local"), act.get("moving_time"), "health")
        if _hd and _hd["kind"] == "offer" and _hd.get("status") == "offered":
            TABLE.delete_item(Key={"PK": f"USER#{sub}", "SK": _hd["sk"]})
            print(f"removed Health offer {_hd['sk']}: same workout arrived from Strava ({activity_id}) sub {sub}")
        elif _hd and _hd["kind"] == "suggestion":
            act["_replaces_health"] = _hd["sk"]
            print(f"Strava {activity_id} replaces Health suggestion on {_hd['sk']} (same workout) sub {sub}")
    cands = _cands(sub, date, stype, include_logged=True); reason = ""
    if cands and all(c.get("logStatus") in ("complete", "missed") for c in cands):
        reason = "same day, already logged"
    if len(cands) == 0:
        near = _cands(sub, _shift(date, -1), stype) + _cands(sub, _shift(date, 1), stype)
        if len(near) == 1: cands = near; reason = "matched adjacent day"
        else: reason = f"no {stype} scheduled on {date} (adjacent days: {len(near)})"
    elif len(cands) > 1:
        plan = [c for c in cands if (c.get("planTitle") or "") != "My Workouts"]
        pool = plan or cands
        pool.sort(key=lambda c: c["SK"])
        reason = (reason + "; " if reason else "") + f"chose 1 of {len(cands)} same-day {stype} sessions"
        cands = [pool[0]]
    _mark_seen(rec, activity_id)
    if len(cands) != 1:
        print(f"unmatched ({source}): {reason} sub {sub}")
        _offer_put(sub, act, stype, reason)   # v5.5
        TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": rec.get("SK") or "STRAVA"},
            UpdateExpression="SET lastUnmatched=:u",
            ExpressionAttributeValues={":u": {"activityId": int(activity_id),
                "date": date, "type": stype, "candidates": 0, "reason": reason,
                "name": (act.get("name") or "")[:80], "at": int(time.time())}})
        return
    # v5.4: a second, shorter activity must not replace a longer one already on this session
    _cur = cands[0].get("stravaSuggestion") or {}
    _new_secs = int(act.get("moving_time") or 0)
    try:
        _cur_id = int(_cur.get("activityId") or 0); _cur_secs = int(_cur.get("movingTimeSeconds") or 0)
    except Exception:
        _cur_id, _cur_secs = 0, 0
    if _cur_id and _cur_id != int(activity_id) and _cur_secs >= _new_secs and not act.get("_replaces_health"):   # v5.8
        print(f"kept longer activity ({source}): {cands[0]['SK']} keeps {_cur_id} ({_cur_secs}s); skipped {activity_id} ({_new_secs}s) sub {sub}")
        _offer_put(sub, act, stype, "second activity for a session that already has one")   # v5.5
        TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": rec.get("SK") or "STRAVA"},
            UpdateExpression="SET lastUnmatched=:u",
            ExpressionAttributeValues={":u": {"activityId": int(activity_id),
                "date": date, "type": stype, "candidates": 1,
                "reason": f"shorter than the activity already on that session (kept {_cur_id})",
                "name": (act.get("name") or "")[:80], "at": int(time.time())}})
        return
    laps = []
    if act.get("_laps") is not None:          # v5.7: Health activities bring their own laps
        laps = act["_laps"]
    else:
        try:
            laps = _get(f"https://www.strava.com/api/v3/activities/{activity_id}/laps", token)
        except Exception as e:
            print(f"laps fetch failed: {e}")
    sug = {"activityId": int(activity_id),
           "name": (act.get("name") or "")[:120],
           "distanceMeters": int(act.get("distance") or 0),
           "movingTimeSeconds": int(act.get("moving_time") or 0),
           "startLocal": act.get("start_date_local", ""),
           "laps": [{"order": i + 1,
                     "seconds": int(l.get("moving_time") or l.get("elapsed_time") or 0),
                     "distanceMeters": int(l.get("distance") or 0)}
                    for i, l in enumerate(laps[:40])],
           "fetchedAt": int(time.time())}
    if act.get("_source"):                    # v5.7
        sug["source"] = str(act["_source"]); sug["sourceName"] = str(act.get("_sourceName") or "")[:40]
    if _cur_id and _cur_id != int(activity_id) and cands[0].get("logStatus") not in ("complete", "missed"):   # v5.5
        if not (act.get("_replaces_health") and str(_cur.get("source") or "strava") == "health"):   # v5.8: same workout, don't re-offer
            _offer_from_suggestion(sub, _cur, stype)   # the activity being replaced goes back to the athlete as an offer
    TABLE.update_item(Key={"PK": cands[0]["PK"], "SK": cands[0]["SK"]},
        UpdateExpression="SET stravaSuggestion=:s, stravaActivityId=:a",
        ExpressionAttributeValues={":s": sug, ":a": int(activity_id)})
    TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": rec.get("SK") or "STRAVA"},
        UpdateExpression="SET lastMatched=:m",
        ExpressionAttributeValues={":m": {"activityId": int(activity_id), "date": date,
            "type": stype, "sk": cands[0]["SK"], "reason": reason or "exact",
            "at": int(time.time())}})
    print(f"suggestion attached ({source}): {cands[0]['SK']} <- activity {activity_id} ({len(sug['laps'])} laps) {reason}")

def _reconcile_rec(rec, days):
    """Pull recent activities for one linked athlete and match any not yet seen."""
    token = _fresh_token(rec)
    if not token:
        print(f"reconcile: no token for {rec['PK']}"); return 0
    after = int(time.time()) - days * 86400
    try:
        acts = _get(f"https://www.strava.com/api/v3/athlete/activities?after={after}&per_page=50", token)
    except Exception as e:
        print(f"reconcile: list failed for {rec['PK']}: {e}"); return 0
    if not isinstance(acts, list):
        print(f"reconcile: unexpected list response for {rec['PK']}: {str(acts)[:120]}"); return 0
    seen = _seen(rec); n = 0
    for a in sorted(acts, key=lambda x: x.get("start_date", "")):
        if int(a.get("id", 0)) in seen: continue
        try:
            _match_activity([rec], token, a, source="reconcile"); n += 1
        except Exception as e:
            print(f"reconcile: match failed {a.get('id')} for {rec['PK']}: {e}")
    TABLE.update_item(Key={"PK": rec["PK"], "SK": "STRAVA"},
        UpdateExpression="SET lastReconcileAt=:t", ExpressionAttributeValues={":t": int(time.time())})
    return n

def reconcile(days=2):
    recs = _scan_all(FilterExpression=Attr("itemType").eq("STRAVA"))
    total = 0
    for rec in recs:
        total += _reconcile_rec(rec, days)
    print(f"reconcile: {len(recs)} athlete(s), {total} new activit(ies) processed")
    return {"athletes": len(recs), "processed": total}

def lambda_handler(event, context):
    if isinstance(event, dict) and event.get("task") == "reconcile":
        return _resp(200, reconcile(days=int(event.get("days", 2))))
    if isinstance(event, dict) and event.get("task") == "offerBackfill":   # v5.5, manual only
        return _resp(200, offer_backfill(days=int(event.get("days", 3)), only_sub=event.get("sub")))
    rk = event.get("routeKey", "")
    claims = (event.get("requestContext", {}).get("authorizer", {})
              .get("jwt", {}).get("claims", {}))
    sub = claims.get("sub")

    if rk == "GET /strava/webhook":
        q = event.get("queryStringParameters") or {}
        if q.get("hub.mode") == "subscribe" and q.get("hub.verify_token") == VERIFY:
            return _resp(200, {"hub.challenge": q.get("hub.challenge", "")})
        return _resp(403, {"error": "verify failed"})

    if rk == "POST /strava/webhook":
        try:
            ev = json.loads(event.get("body") or "{}")
        except ValueError:
            return _resp(200, {"ok": True})
        print(f"webhook event: owner={ev.get('owner_id')} {ev.get('object_type')}/{ev.get('aspect_type')} object={ev.get('object_id')} updates={ev.get('updates')}")
        try:
            for rec in _by_strava_athlete(ev.get("owner_id") or 0):   # v5.3 GSI2
                TABLE.update_item(Key={"PK": rec["PK"], "SK": "STRAVA"},
                    UpdateExpression="SET lastEventAt=:t, lastEventType=:k",
                    ExpressionAttributeValues={":t": int(time.time()),
                        ":k": f"{ev.get('object_type')}.{ev.get('aspect_type')}"})
                if ev.get("object_type") == "athlete" and str((ev.get("updates") or {}).get("authorized")) == "false":
                    TABLE.delete_item(Key={"PK": rec["PK"], "SK": "STRAVA"})
                    print(f"webhook: athlete {ev.get('owner_id')} deauthorized -> unlinked {rec['PK']}")
        except Exception as e:
            print(f"webhook stamp error: {e}")
        if ev.get("object_type") == "activity" and ev.get("aspect_type") == "create":
            try:
                _handle_activity(ev.get("owner_id"), ev.get("object_id"))
            except Exception as e:
                print(f"webhook processing error: {e}")
        return _resp(200, {"ok": True})

    if rk == "GET /strava/connect":
        if not sub: return _resp(401, {"error": "auth required"})
        state = uuid.uuid4().hex
        TABLE.put_item(Item={"PK": f"STRAVASTATE#{state}", "SK": "STATE",
                             "itemType": "STRAVASTATE", "sub": sub,
                             "expires": int(time.time()) + 600})
        url = ("https://www.strava.com/oauth/authorize?client_id=" + CID +
               "&redirect_uri=" + urllib.parse.quote(API_BASE + "/strava/callback") +
               "&response_type=code&approval_prompt=auto"
               "&scope=activity:read_all&state=" + state)
        return _resp(200, {"authorizeUrl": url})

    if rk == "GET /strava/callback":
        q = event.get("queryStringParameters") or {}
        state, code = q.get("state"), q.get("code")
        if q.get("error"): return _html(200, "Strava connection was cancelled.")
        if not state or not code: return _html(400, "Missing parameters.")
        st = TABLE.get_item(Key={"PK": f"STRAVASTATE#{state}", "SK": "STATE"}).get("Item")
        if not st or int(st.get("expires", 0)) < time.time():
            return _html(400, "This connection link expired \u2014 try again from the app.")
        TABLE.delete_item(Key={"PK": f"STRAVASTATE#{state}", "SK": "STATE"})
        tok = _post("https://www.strava.com/oauth/token", {
            "client_id": CID, "client_secret": SECRET,
            "code": code, "grant_type": "authorization_code"})
        if "access_token" not in tok:
            print(f"strava token exchange failed: {tok}")
            return _html(502, "Strava connection failed \u2014 try again.")
        ath = tok.get("athlete") or {}
        TABLE.put_item(Item={"PK": f"USER#{st['sub']}", "SK": "STRAVA",
            "itemType": "STRAVA",
            "stravaAthleteId": int(ath.get("id", 0)),
            "accessToken": tok["access_token"],
            "refreshToken": tok["refresh_token"],
            "expiresAt": int(tok["expires_at"]),
            "connectedAt": int(time.time()),
            "athleteName": f"{ath.get('firstname','')} {ath.get('lastname','')}".strip()})
        try:   # v5: backfill so the link shows results right away
            rec = TABLE.get_item(Key={"PK": f"USER#{st['sub']}", "SK": "STRAVA"}).get("Item")
            n = _reconcile_rec(rec, BACKFILL_DAYS) if rec else 0
            print(f"connect backfill for {st['sub']}: {n} activit(ies)")
        except Exception as e:
            print(f"connect backfill failed: {e}")
        return _html(200, "Strava connected \u2713")

    if rk == "GET /strava/status":
        if not sub: return _resp(401, {"error": "auth required"})
        it = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "STRAVA"}).get("Item")
        if not it: return _resp(200, {"connected": False})
        return _resp(200, {"connected": True,
                           "athleteName": it.get("athleteName", ""),
                           "since": it.get("connectedAt"),
                           "lastEventAt": it.get("lastEventAt"), "lastReconcileAt": it.get("lastReconcileAt"),
                           "lastMatched": it.get("lastMatched"), "lastUnmatched": it.get("lastUnmatched")})

    if rk == "POST /strava/disconnect":
        if not sub: return _resp(401, {"error": "auth required"})
        TABLE.delete_item(Key={"PK": f"USER#{sub}", "SK": "STRAVA"})
        return _resp(200, {"ok": True})

    # ---------- v5.5 offers ----------
    # ---- v5.7 Apple Health ----
    if rk == "GET /health/connection":   # v5.10
        if not sub: return _resp(401, {"error": "auth required"})
        rec = _health_rec(sub, create=False)
        if not rec: return _resp(200, {"connected": False})
        return _resp(200, {"connected": True, "connectedAt": int(rec.get("connectedAt") or 0),
                           "watchPaired": bool(rec.get("watchPaired")), "lastSeenAt": int(rec.get("lastSeenAt") or 0),
                           "sourceNames": list(rec.get("sourceNames") or [])[:10]})
    if rk == "POST /health/connection":
        if not sub: return _resp(401, {"error": "auth required"})
        try: b = json.loads(event.get("body") or "{}")
        except ValueError: return _resp(400, {"error": "bad JSON"})
        rec = _health_rec(sub)
        TABLE.update_item(Key={"PK": rec["PK"], "SK": "HEALTH"},
            UpdateExpression="SET watchPaired=:w, sourceNames=:n, lastSeenAt=:t",
            ExpressionAttributeValues={":w": bool(b.get("watchPaired")), ":n": [str(x)[:40] for x in (b.get("sourceNames") or [])][:10],
                                       ":t": int(time.time())})
        return _resp(200, {"ok": True, "connectedAt": int(rec.get("connectedAt") or time.time())})
    if rk == "DELETE /health/connection":
        if not sub: return _resp(401, {"error": "auth required"})
        TABLE.delete_item(Key={"PK": f"USER#{sub}", "SK": "HEALTH"})
        return _resp(200, {"ok": True})
    if rk == "POST /health/activities":
        if not sub: return _resp(401, {"error": "auth required"})
        try: b = json.loads(event.get("body") or "{}")
        except ValueError: return _resp(400, {"error": "bad JSON"})
        acts = b.get("activities")
        if not isinstance(acts, list) or len(acts) > 50: return _resp(400, {"error": "activities: list of at most 50"})
        rec = _health_rec(sub)
        seen = _seen(rec)
        matched = offered = dup = skipped = 0; results = []   # v5.9
        for a in acts:
            conv = _health_to_act(a) if isinstance(a, dict) else None
            if not conv: skipped += 1; results.append(_hres(a, "skipped", None, reason="invalid")); continue   # v5.9
            act, stype = conv
            hid = act["id"]; date = act["start_date_local"][:10]
            if hid in seen: skipped += 1; results.append(_hres(a, "skipped", date, reason="seen")); continue   # v5.9
            if _health_duplicate(sub, date, stype, act["start_date_local"]) or _overlap_duplicate(sub, date, stype, act["start_date_local"], act["moving_time"], "strava") \
                    or _overlap_duplicate(sub, date, stype, act["start_date_local"], act["moving_time"], "health"):   # v5.8 + v5.11 (health vs health)
                dup += 1; _mark_seen(rec, hid); results.append(_hres(a, "duplicate", date)); print(f"health duplicate of a Strava activity: {hid} {date} sub {sub}"); continue   # v5.9
            _match_activity([rec], None, act, source="health")
            _s = _health_session_for(sub, hid, date)   # v5.9
            if _s: matched += 1; results.append(_hres(a, "matched", date, _s))
            elif _offer_get(sub, hid, date): offered += 1; results.append(_hres(a, "offered", date))
            else: skipped += 1; results.append(_hres(a, "skipped", date, reason="unmatched"))
        TABLE.update_item(Key={"PK": rec["PK"], "SK": "HEALTH"}, UpdateExpression="SET lastSeenAt=:t",
                          ExpressionAttributeValues={":t": int(time.time())})
        print(f"health activities sub {sub}: {len(acts)} in, matched {matched} offered {offered} dup {dup} skipped {skipped}")
        return _resp(200, {"matched": matched, "offered": offered, "duplicates": dup, "skipped": skipped, "results": results})   # v5.9

    if rk == "GET /strava/offers":
        if not sub: return _resp(401, {"error": "auth required"})
        q = event.get("queryStringParameters") or {}
        import datetime as _d
        _today = _d.datetime.now(_d.timezone.utc).date()
        frm = str(q.get("from") or (_today - _d.timedelta(days=OFFER_DAYS)).isoformat())[:10]
        to = str(q.get("to") or (_today + _d.timedelta(days=1)).isoformat())[:10]
        out = []
        kw = {"KeyConditionExpression": Key("PK").eq(f"USER#{sub}") &
              Key("SK").between(f"STRAVAACT#{frm}", f"STRAVAACT#{to}#~")}
        while True:
            r = TABLE.query(**kw)
            out += [_offer_public(o) for o in r.get("Items", []) if o.get("status") == "offered"]
            if "LastEvaluatedKey" not in r: break
            kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
        out.sort(key=lambda o: str(o.get("startLocal") or o.get("date") or ""))
        return _resp(200, {"offers": out, "count": len(out)})

    if rk in ("POST /strava/offers/add", "POST /strava/offers/attach", "POST /strava/offers/dismiss"):
        if not sub: return _resp(401, {"error": "auth required"})
        try: b = json.loads(event.get("body") or "{}")
        except ValueError: return _resp(400, {"error": "bad JSON"})
        o = _offer_get(sub, b.get("activityId"), b.get("date"))
        if not o: return _resp(404, {"error": "activity not found"})
        if rk == "POST /strava/offers/add":
            code, body = _offer_add(sub, o)
            return _resp(code, body)
        if o.get("status") != "offered":
            return _resp(409, {"error": f"this activity was already {o.get('status')}"})
        if rk == "POST /strava/offers/dismiss":
            if not _offer_claim(o, "dismissed"): return _resp(409, {"error": "this activity was already handled"})
            return _resp(200, {"ok": True})
        ssk = str(b.get("sessionSK") or "")
        if not ssk.startswith("SCHED#"): return _resp(400, {"error": "sessionSK required"})
        code, body = _offer_attach(sub, o, ssk)
        return _resp(code, body)

    if rk == "POST /strava/offers/reopen":   # v5.6: undo an Add
        if not sub: return _resp(401, {"error": "auth required"})
        try: b = json.loads(event.get("body") or "{}")
        except ValueError: return _resp(400, {"error": "bad JSON"})
        o = _offer_get(sub, b.get("activityId"), b.get("date"))
        if not o: return _resp(404, {"error": "activity not found"})
        if o.get("status") != "added":
            return _resp(409, {"error": f"this activity is {o.get('status')}, not added"})
        ssk = str(o.get("sessionSK") or "")
        if ssk:
            s = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": ssk}).get("Item")
            if s and s.get("source") != "strava-add":
                return _resp(409, {"error": "that entry wasn't created by Add"})
            if s:
                TABLE.delete_item(Key={"PK": f"USER#{sub}", "SK": ssk})
        TABLE.update_item(Key={"PK": o["PK"], "SK": o["SK"]},
                          UpdateExpression="SET #s = :o, reopenedAt = :t REMOVE sessionSK, actedAt",
                          ExpressionAttributeNames={"#s": "status"},
                          ExpressionAttributeValues={":o": "offered", ":t": int(time.time())})
        print(f"offer reopened: {o['SK']} (session {ssk or '-'} removed) sub {sub}")
        return _resp(200, {"ok": True, "date": o.get("date")})

    if rk == "POST /strava/suggestion/release":
        if not sub: return _resp(401, {"error": "auth required"})
        try: b = json.loads(event.get("body") or "{}")
        except ValueError: return _resp(400, {"error": "bad JSON"})
        ssk = str(b.get("sessionSK") or "")
        if not ssk.startswith("SCHED#"): return _resp(400, {"error": "sessionSK required"})
        s = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": ssk}).get("Item")
        if not s: return _resp(404, {"error": "session not found"})
        sug = s.get("stravaSuggestion")
        if not sug: return _resp(404, {"error": "no Strava activity on that session"})
        offered = _offer_from_suggestion(sub, sug, s.get("sessionType"))
        TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": ssk},
                          UpdateExpression="REMOVE stravaSuggestion, stravaActivityId")
        return _resp(200, {"ok": True, "offered": bool(offered)})

    return _resp(404, {"error": f"no route {rk}"})
