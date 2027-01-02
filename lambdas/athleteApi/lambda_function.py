import numbers
import datetime
"""GET FIT API v66 = install beacon: PUBLIC POST /install writes INSTALL#<uuid>/META (idempotent, GSI1 INSTALL); POST /me/profile accepts installId (PROFILE.installId + INSTALL.linkedSub); GET /coach/installs?days=N.
GET FIT API v65.8.2 = chat push to the athlete carries aps.badge = unread chat count (_push_data takes an optional badge).
GET FIT API v65.8.1 = PROFILE.chatEnabled toggle gates the athlete chat (POST /coach/athletes/chat-enabled; auto-on when the coach messages first); CHAT heads indexed under CHAT#<coach>; GET /coach/chat lists every thread.
GET FIT API v65.8 = coach chat: one comment thread per coached athlete (head row USER#<sub>/CHAT, messages CMT#CHAT#...); GET /me/chat/status, GET/POST /me/chat (403 unless coached), GET /coach/chat; /me/comments and /coach/comments accept sessionSK "CHAT"; athlete chat messages also email the coach.
GET FIT API v65.5 = optional mobile number + SMS consent on the profile (POST /me/profile mobileNumber, smsConsent, smsConsentSource, smsConsentVersion; GET /me/profile returns mobileNumber, smsConsent, mobileVerified). Each grant or revoke writes a SMSCONSENT# record with time and IP. The number is never returned to the coach.
GET FIT API v65.6 = coach roster carries Apple Health link state; coach feed carries stravaActivityId + activity source for links.
GET FIT API v65.3.1 = plan request accepts any non-empty note.
GET FIT API v65.4 = every SCHED# query walks all DynamoDB pages (/me/schedule no longer truncates at 1 MB; same for end-enrollment, leave-plan, coach remove, coach stats).
GET FIT API v65.3 = POST /me/plan-request (custom plan request: row + email to the coach, one per athlete per day), GET /coach/plan-requests; subscription currentPeriodEnd from the Apple entitlement when a transaction is attached.
GET FIT API v65.2 = a new subscriber gets week 1 at once (delivery horizon = max(this Saturday, anchor+6d)); SUB.billingMode storekit when a transaction is attached.
GET FIT API v65.1 = paid mode applies only to app builds >= CONFIG/BILLING.minPaidBuild (default 28); /coach/plans returns productId; unverifiable Apple notifications log WARN not ERROR.
GET FIT API v65.0 = billing: CONFIG/BILLING mode switch, PROFILE.billingExempt, ENT# entitlements from Apple-verified StoreKit transactions (POST /me/iap) and App Store Server Notifications (POST /apple/notifications, public), GET /me/billing, 402 gate on self-serve enroll, coach billing routes.
GET FIT API v64.10.2 = a run cell mentioning "benchmark" (or "impressive") is no longer typed strength.
GET FIT API v64.10.1 = bare run refs ("@ 90% of 10k", "of half marathon") resolve server-side like they do in the app.
GET FIT API v64.10 = swim time-trial refs ("400 TT pace" -> 400y Swim); only catalog benchmarks are stored as refs; ":20 rest"; reparse retype:true re-derives sessionType/title from the TYPE keyword.
GET FIT API v64.9.2 = hotfix: reparse route no longer shadows _today() (every route calling _today() returned 500 since v64.9).
GET FIT API v64.9.1 = pace on interval lines ("6x2 min @ 5k TT pace"), %-ranges take the low end, effort-only "@ 90%" stores no ref; reparse only stamps known time trials.
GET FIT API v64.9 = benchmark refs survive trailing notes ("5k TT - begin taper"); a time-trial line inside a bigger cell sets establishesBenchmark; POST /coach/plans/reparse re-runs the parser over a plan.
GET FIT API v64.8 = /me/schedule sends planWeeks (total weeks in the plan) and titles time-trial sessions "Today's Time Trial".
GET FIT API v64.7 = /me/schedule marks benchmark-setting sessions (establishesBenchmark); one BENCH row per time trial across nearby dates; deleting a time trial removes the server copy too.
GET FIT API v64.6 = v64.5 also fires when the session text is a bare time trial ("5k TT") but the type chip says run (dashboard-added sessions).
GET FIT API v64.5 = a completed time-trial session writes its benchmark (POST /logs; see _tt_benchmark).
GET FIT API v64.4 = edit training days after enrolling (GET /me/enrollments/schedule, POST /me|/coach/enrollments/reschedule).
GET FIT API v64.3 = roster carries Strava health fields (Members column).
GET FIT API v64.2 = GET /me/races (coach RACE# rows + active enrollment races; future only; daysUntil).
GET FIT API v64.1 = POST /coach/plans/delete (409 while actively enrolled unless force; removes PLAN# META+SESSION rows).
GET FIT API v64.0 = birthdays (PROFILE.birthDate; age + nextBirthdayDays in /me/profile and roster; POST /coach/athletes/birthday).
GET FIT API v60.4 = next week delivered on Sunday (Mon-Sat see through this Sunday; Sunday sees through next Sunday).
GET FIT API v60.3 = profile photos (presign kind=profile, photoKey on PROFILE, photoUrl in roster) + GET /me/profile + POST /coach/athletes/photo.
GET FIT API v59.4 = v59.3 + athlete groups (tags) + archived flag in the roster. Route: POST /coach/athletes/tags.
GET FIT API v59.3 = v59.2 + self-logged workouts (POST /me/sessions) start the comment thread like /logs does.
GET FIT API v59.2 = v59.1 + feed rows carry SK (dashboard opens threads from Recent Activity).
GET FIT API v59.1 = v59 + DEFAULT_COACH_SUB fallback (unlinked athletes' comments still reach the coach).
GET FIT API v59 = v58 + workout comments (athlete <-> coach threads on a session; see _comment_add).
  Rows: USER#<athlete> / CMT#<sessionUUID>#<ts>#<id>  {author, authorSub, authorName, text, createdAt, readByCoachAt, readByAthleteAt}
  SCHED row gets commentCount, lastCommentAt, lastCommentBy, athleteUnread (coach msgs the athlete hasn't opened).
  Coach inbox = GSI1 query CMTINBOX#<coachSub> (athlete-authored rows until the coach opens the thread).
  Routes: GET/POST /me/comments  ·  GET /coach/comments/inbox  ·  GET/POST /coach/comments
  POST /logs with a comment also starts the thread (message #0). Pushes carry kind=comment + sessionSK.
GET FIT API v58 = v57 + last-seen/build stamping on PROFILE (see _stamp_last_seen).
GET FIT API v5 = v4 + rolling subscriptions.
New: POST /subscriptions {planId,startDate,chosenWeekdays?}   test-mode subscribe, delivers weeks 1-4
     GET  /me/subscriptions
     POST /subscriptions/cancel {planId}                       autoRenew off; delivered weeks stay
     POST /coach/subscriptions/grant {athleteSub,planId,startDate,chosenWeekdays?}
EventBridge daily: {"task":"deliverWeeks"} -> renew active subs (+28d, +4 weeks), expire lapsed.
Looping: delivered week D serves content week ((D-1) mod totalWeeks)+1.
"""
import json, os, re, csv, io, uuid, random, datetime
import boto3
from boto3.dynamodb.conditions import Key, Attr
from decimal import Decimal

TABLE = boto3.resource("dynamodb").Table("GetFit")
S3 = boto3.client("s3")
IDP = boto3.client("cognito-idp")
SNS = boto3.client("sns")
PLATFORM_ARN = os.environ.get("APNS_PLATFORM_ARN", "")
PLATFORM_ARN_PROD = "arn:aws:sns:us-east-1:446100759389:app/APNS/getfit-apns-prod"
BUCKET = os.environ.get("PHOTO_BUCKET", "")
POOL_ID = os.environ.get("POOL_ID", "")

# v58-last-seen: stamp who is on what build. Additive, non-fatal.
# Reads X-App-Version / X-App-Build / X-OS-Version / X-Device-Model headers
# (case-insensitive; sent by iOS build 20+). Attributes are only written when
# the header is present, so older clients still refresh lastSeenAt without
# blanking a version they never reported. firstSeenAt is set once.
def _stamp_last_seen(event, user_sub):
    try:
        hdrs = {str(k).lower(): v for k, v in (event.get("headers") or {}).items() if k}
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        expr = ["lastSeenAt = :t", "firstSeenAt = if_not_exists(firstSeenAt, :t)"]
        vals = {":t": now}
        for hdr, attr, ph in (("x-app-version", "lastAppVersion", ":v"),
                              ("x-app-build", "lastAppBuild", ":b"),
                              ("x-os-version", "lastOSVersion", ":o"),
                              ("x-device-model", "lastDeviceModel", ":d")):
            val = str(hdrs.get(hdr) or "").strip()[:48]
            if val:
                expr.append(f"{attr} = {ph}"); vals[ph] = val
        TABLE.update_item(Key={"PK": f"USER#{user_sub}", "SK": "PROFILE"},
            UpdateExpression="SET " + ", ".join(expr),
            ExpressionAttributeValues=vals)
    except Exception as e:
        print(f"[v58 last-seen] non-fatal: {e}")

def _clean(o):
    if isinstance(o, list): return [_clean(x) for x in o]
    if isinstance(o, dict): return {k: _clean(v) for k, v in o.items()}
    if isinstance(o, Decimal): return int(o) if o % 1 == 0 else float(o)
    return o
def _resp(code, body):
    return {"statusCode": code, "headers": {"Content-Type": "application/json"},
            "body": json.dumps(_clean(body))}
# v56-benchmark-delete
# v57-row-brick-types
def _claims(e): return e["requestContext"]["authorizer"]["jwt"]["claims"]
def _is_coach(e): return "coaches" in str(_claims(e).get("cognito:groups", ""))

# v64.0 birthdays
def _parse_birth(v):
    """'YYYY-MM-DD' -> date, or None. Rejects nonsense (before 1920, under 5 years old)."""
    try:
        d = datetime.date.fromisoformat(str(v)[:10])
    except Exception:
        return None
    t = _today()
    if d.year < 1920 or d > t.replace(year=t.year - 5): return None
    return d
def _age_from_birth(v, today=None):
    d = _parse_birth(v)
    if not d: return None
    t = today or _today()
    return t.year - d.year - ((t.month, t.day) < (d.month, d.day))
def _days_to_birthday(v, today=None):
    """0 = today. Feb 29 birthdays celebrate Feb 28 in non-leap years."""
    d = _parse_birth(v)
    if not d: return None
    t = today or _today()
    def nxt(y):
        try: return datetime.date(y, d.month, d.day)
        except ValueError: return datetime.date(y, 2, 28)
    n = nxt(t.year)
    if n < t: n = nxt(t.year + 1)
    return (n - t).days
def _body(e): return json.loads(e.get("body") or "{}", parse_float=Decimal)
def _py_weekday(wd): return (int(wd) - 2) % 7
def _first_on_or_after(start, wd):
    d = start
    while d.weekday() != _py_weekday(wd): d += datetime.timedelta(days=1)
    return d
def _today(): return datetime.date.today()

# ---------- CSV parser (unchanged grammar) ----------
WEEKDAYS = ["sunday","monday","tuesday","wednesday","thursday","friday","saturday"]
BENCH_MAP = {"5k tt":"5K Time Trial","5k time trial":"5K Time Trial","10k tt":"10K",
             "1 mile tt":"1 Mile","mile tt":"1 Mile","1/2 marathon tt":"Half Marathon",
             "half marathon tt":"Half Marathon","1/2 marathon":"Half Marathon",
             "10m tt":"10 Mile","10 mile tt":"10 Mile"}
for _d in ("400", "500", "1000"):   # v64.10: swim time trials -> the catalog's yard benchmarks
    for _u in ("", "m", "y", " m", " y"):
        BENCH_MAP[f"{_d}{_u} tt"] = f"{_d}y Swim"
        BENCH_MAP[f"{_d}{_u} time trial"] = f"{_d}y Swim"
BENCH_MAP.update({"5k": "5K Time Trial", "10k": "10K", "1 mile": "1 Mile", "mile": "1 Mile",   # v64.10.1: bare refs, as the app accepts
                  "half marathon": "Half Marathon", "half": "Half Marathon", "10 mile": "10 Mile", "10m": "10 Mile"})
_CATALOG_REFS = set(BENCH_MAP.values())
def _is_catalog_ref(ref):
    """v64.10: a ref the app can resolve — run TT names, '<lift> 1RM', '<n>y Swim'."""
    r = (ref or "").strip()
    return bool(r) and (r in _CATALOG_REFS or r.lower().endswith(" 1rm") or r.lower().endswith(" swim"))
_REF_TAIL = re.compile(r"\s*(?:[-\u2013\u2014]\s|;|\bthen\b|\brest\b|\bw/|\bwith\b|\d+\s*(?:sec|secs|min|mins|s)\b).*$", re.I | re.S)   # v64.9.1
_TT_LINE_RE = re.compile(r"(?<!of\s)\b(" + "|".join(sorted((re.escape(k) for k in BENCH_MAP
                         if k.endswith("tt") or "time trial" in k), key=len, reverse=True)) + r")\b")   # v64.9
def norm_ref(r):
    r = _REF_TAIL.sub("", r.strip()).strip()   # v64.9: "5k TT - begin taper" -> "5k TT"
    return BENCH_MAP.get(r.lower(), r)
_PCT_RE = re.compile(r"@\s*(\d+)(?:\s*[-\u2013]\s*\d+)?\s*%\s*(?:of\s*)?([^,\n(\u00b7|]*)", re.I)   # v64.10: also stops at "·" / "|"
_PACE_RE = re.compile(r"@\s*([^,\n(\u00b7|]+?)\s+pace\b", re.I)
def _pct_intensity(text):
    """v64.9.1: '@ 75% of 5k TT' | '@ 78-80% of 5k TT' (low end) | '@ 5k TT pace' -> intensity dict, else None.
    '@ 68%' / '@ 90% then ...' with no benchmark after it -> None (the app derives lift % from the movement's 1RM)."""
    m = _PCT_RE.search(text)
    if m:
        ref = norm_ref(m.group(2))
        return {"kind": "percentBenchmark", "value": Decimal(m.group(1)), "benchmarkRef": ref} if _is_catalog_ref(ref) else None
    m = _PACE_RE.search(text)
    if m:
        ref = norm_ref(m.group(1))
        return {"kind": "percentBenchmark", "value": Decimal(100), "benchmarkRef": ref} if _is_catalog_ref(ref) else None
    return None   # v64.10: a ref the app cannot resolve is not stored at all
def wd_cell(c):
    cl = c.strip().lower()
    for i, w in enumerate(WEEKDAYS):
        if w in cl: return i + 1
    return None
def dayn_cell(c):
    m = re.fullmatch(r"day\s*(\d+)", c.strip(), re.I)
    return int(m.group(1)) if m else None
def is_header(cells):
    return sum(1 for c in cells if wd_cell(c)) >= 3 or sum(1 for c in cells if dayn_cell(c)) >= 2
def colmap(cells):
    wd, dn = [], []
    for i, c in enumerate(cells):
        cc = c.strip()
        if not cc or "result" in cc.lower(): continue
        w = wd_cell(cc); n = dayn_cell(cc)
        if w: wd.append((i, w, cc))
        elif n: dn.append((i, n, cc))
    if wd: return [(i, w, lbl, w - 1) for (i, w, lbl) in wd], False
    K = len(dn)
    return [(i, None, f"Day {n}", (n - 1) * 7 // K) for (i, n, _) in dn], True
SWIM_SECTIONS = (("warm", "warmup"), ("post", "postwork"), ("cool", "postwork"),
                 ("workout", "workout"), ("main", "workout"))

def _swim_section(line):
    low = line.lower().rstrip(":").strip()
    if len(low) > 24: return None
    for key, sec in SWIM_SECTIONS:
        if low.startswith(key): return sec
    return None

MULTI_CATEGORIES = ("swim", "hybrid", "strength")
SECTION_PREFIXES = (("warm", "warmup"), ("post", "postwork"), ("cool", "postwork"),
                    ("workout", "workout"), ("main", "workout"), ("further", "workout"),
                    ("finisher", "workout"), ("accessory", "workout"), ("core", "workout"))
BODYWEIGHT_MOVES = ("pull up", "pull-up", "pullup", "chin up", "chin-up", "dip", "push up",
                    "push-up", "pushup", "hanging knee raise", "hanging leg raise", "plank",
                    "mountain climber", "pallof", "dead bug", "bird dog", "hollow", "sit up",
                    "sit-up", "burpee", "air squat", "glute bridge", "pistol", "l-sit")
_UNITS = r"(m|meters?|y|yd|yds|yards?|mile|miles|k|km)"
_SKIP_LINE = re.compile(r"^(why|note|notes|total|pace|focus|cue|cues)\s*[:\u2014-]", re.I)

def _split_section_prefix(line):
    """'Warm Up: 400 easy' -> ('warmup', '400 easy'); 'Main Set' -> ('workout', '');
    'Incline Dumbbell Press 4 x 6' -> (None, line)."""
    low = line.lower()
    for key, sec in SECTION_PREFIXES:
        if low.startswith(key):
            head, _, rest = line.partition(":")
            if _ == "":                       # no colon: whole short line is a header
                return (sec, "") if len(line) <= 24 else (None, line)
            if len(head) <= 24:
                return sec, rest.strip()
    return None, line

def _first_keyword(text):
    m = re.match(r"\s*([A-Z]{3,})\s*\u2014", text)
    return m.group(1).lower() if m else ""

def _rest_seconds(low):
    """'15 sec rest' | 'rest 2 min' | 'with 90 sec rest' | 'w/ 2 min' -> seconds or None."""
    m = re.search(r"(\d+)\s*(min(?:ute)?s?|sec(?:ond)?s?|s)\s*(?:of\s*)?rest\b", low)
    if not m:
        m = re.search(r"(?:rest|with|w/)\s*:?\s*(\d+)\s*(min(?:ute)?s?|sec(?:ond)?s?|s)\b", low)
    if not m:
        m2 = re.search(r"(?:@\s*)?:(\d{2})\s*rest\b|\brest\s*@?\s*:(\d{2})\b", low)   # v64.10: swim ":20 rest"
        if m2: return int(m2.group(1) or m2.group(2))
        return None
    return int(m.group(1)) * (60 if m.group(2).startswith("min") else 1)

def _lift_line(line):
    """'E) Cable Lateral Raise: 3 sets x 12-15 reps' -> dict or None."""
    body = re.sub(r"^[A-Za-z]\)\s*", "", line).strip()
    m = re.match(r"^(?P<mv>[A-Za-z][^\d@]*?)\s*[:\u2014-]?\s*(?P<sets>\d+)\s*(?:sets?\s*)?[x\u00d7]\s*(?P<r1>\d+)"
                 r"(?:\s*[-\u2013]\s*(?P<r2>\d+))?\s*(?:reps?)?(?P<tail>.*)$", body, re.I)
    if not m: return None
    tail = m.group("tail").strip()
    if re.match(r"^" + _UNITS + r"\b", tail, re.I): return None            # it's a distance set
    if re.match(r"^(sec|secs|seconds?|min|mins|minutes?)\b", tail, re.I): return None  # timed set
    mv = m.group("mv").strip(" :\u2014-")
    if not mv or mv.lower() in ("core", "workout", "accessory", "finisher"):
        # movement written after the reps: 'Core: 3 sets x 15 Hanging Knee Raises'
        tail_mv = re.split(r"[@,(]|\b(?:with|w/|rest)\b", tail, 1)[0].strip(" :\u2014-")
        tail_mv = re.sub(r"^(?:each\s+\w+\s*)", "", tail_mv).strip()
        if not tail_mv: return None
        mv = tail_mv
    p = {"movement": mv, "sets": int(m.group("sets")), "reps": int(m.group("r1"))}
    low = body.lower()
    pm = _pct_intensity(body)   # v64.9.1
    if pm:
        p["intensity"] = pm
    elif "bodyweight" in low or re.search(r"\bbw\b", low) or any(b in mv.lower() for b in BODYWEIGHT_MOVES):
        p["intensity"] = {"kind": "bodyweight"}
    rs = _rest_seconds(low)
    if rs: p["restSeconds"] = rs
    return p

def _timed_set_line(line):
    """'G) Core: 3 sets x 30 sec Mountain Climber' -> sets + durationSeconds."""
    body = re.sub(r"^[A-Za-z]\)\s*", "", line)
    m = re.search(r"(\d+)\s*(?:sets?\s*)?[x\u00d7]\s*(\d+)\s*(sec|secs|seconds?|min|mins|minutes?)\b", body, re.I)
    if not m: return None
    n = int(m.group(2)); u = m.group(3).lower()
    mv = re.sub(r".*?(sec|secs|seconds?|min|mins|minutes?)\b\s*", "", body, count=1, flags=re.I).strip(" :\u2014-")
    if not mv:
        mv = re.sub(r"\s*\d+\s*(?:sets?\s*)?[x\u00d7].*$", "", body).strip(" :\u2014-") or "Hold"
    return {"movement": mv, "sets": int(m.group(1)), "durationSeconds": n * (60 if u.startswith("min") else 1)}

def _piece_line(line, section, default_move, category):
    """One prescription for a swim/run/lift line. Returns dict (may be annotation-only)."""
    p = {"section": section, "rawText": line}
    low = line.lower()
    if _SKIP_LINE.match(line) or line.startswith("*") or re.fullmatch(r"\d+\s*(rounds?|sets?)\b.*", low):
        p["movement"] = default_move; return p
    lift = _lift_line(line) if category != "swim" else None
    if lift:
        p.update(lift); return p
    timed = _timed_set_line(line) if category != "swim" else None
    if timed:
        p.update(timed)   # v64.9.1: don't return yet — pace + rest below still apply ("6x2 min @ 5k TT pace w/ 90 sec jog")
        _tm = str(timed.get("movement") or "").lower()
        if _tm.startswith("@") or "pace" in _tm or re.search(r"\btt\b|% of", _tm): p["movement"] = default_move
    else:
        p["movement"] = default_move
    body = re.sub(r"^\d+\s*[-\u2013]\s*\d+\s*\.\s*", "", line)
    body = re.sub(r"^[A-Za-z]\)\s*", "", body)
    # N x <distance>[unit]
    m = None if timed else re.search(r"(\d+)\s*[x\u00d7]\s*(\d+(?:\.\d+)?)\s*" + _UNITS + r"?\b", body, re.I)
    if m:
        p["sets"] = int(m.group(1)); d = float(m.group(2)); u = (m.group(3) or "").lower()
        if "mile" in u: d = d * 1609.344
        elif u in ("k", "km"): d = d * 1000
        p["distanceMeters"] = Decimal(str(d))
    elif not timed:
        # bare leading distance: '400 easy' (swim) or '400m easy' / '1 mile easy'
        m2 = re.match(r"^(\d+(?:,\d{3})*)\s*" + _UNITS + r"?\b(?!\s*\.)", body, re.I)
        if m2 and (category == "swim" or m2.group(2)):
            d = float(m2.group(1).replace(",", "")); u = (m2.group(2) or "").lower()
            if "mile" in u: d = d * 1609.344
            elif u in ("k", "km"): d = d * 1000
            p["sets"] = 1; p["distanceMeters"] = Decimal(str(d))
    # tempo / timed continuous: '25 min tempo', '60 min easy', '60-90 min'
    if "durationSeconds" not in p and "distanceMeters" not in p:
        m = re.search(r"(\d+)\s*(?:[-\u2013]\s*\d+\s*)?min(?:ute)?s?\b", low)
        if m: p["durationSeconds"] = int(m.group(1)) * 60
    # send-off / interval
    m = re.search(r"@\s*(\d+):(\d{2})", body)
    if m: p["intervalSeconds"] = int(m.group(1)) * 60 + int(m.group(2))
    # rest in min or sec, number-first or word-first
    rs = _rest_seconds(low)
    if rs: p["restSeconds"] = rs
    # pace  (v64.9.1: one helper; ranges, effort-only %)
    _pi = _pct_intensity(line)
    if _pi: p["intensity"] = _pi
    if "for time" in low: p["forTime"] = True
    return p

def parse_cell_multi(text, category=None):
    """Swim, hybrid and strength plans: one prescription per line, tagged with its section.
    warmup/postwork = done-or-not; workout = per-piece logging (time, distance or weight/reps)."""
    cat = (category or "").lower()
    if cat not in MULTI_CATEGORIES:
        return [parse_cell(text)]
    kw = _first_keyword(text)
    default_move = "Swim" if (cat == "swim" or kw == "swim") else ("Run" if kw == "run" else "Run")
    out, section = [], "workout"
    lines = [l.strip() for l in str(text).splitlines() if l.strip()]
    if lines and re.match(r"^[A-Z]{3,}\s*\u2014", lines[0]):
        lines = lines[1:]                      # 'SWIM \u2014 Threshold' title line is not a piece
    for line in lines:
        sec, rest = _split_section_prefix(line)
        if sec is not None:
            section = sec
            if not rest: continue
            line = rest
        low = line.lower()
        m = re.fullmatch(r"rest\s*:?\s*(\d+)\s*(min(?:ute)?s?|sec(?:ond)?s?|s)?\.?", low)
        if m:
            secs = int(m.group(1)) * (60 if (m.group(2) or "").startswith("min") else 1)
            if out: out[-1]["restSeconds"] = secs
            continue
        p = _piece_line(line, section, default_move, cat)
        p["order"] = len(out)
        out.append(p)
    return out or [parse_cell(text)]

def parse_cell(text):
    p = {"order": 0, "movement": "Run", "rawText": text}
    t = text.lower()
    m = re.search(r"(\d+)\s*[-\u2013]?\s*\d*\s*[\*x]\s*(\d+(?:\.\d+)?)\s*(m|mile|miles|k|km)\b", t)
    if m:
        p["sets"] = int(m.group(1)); d = float(m.group(2)); u = m.group(3)
        p["distanceMeters"] = Decimal(str(d * (1609.344 if "mile" in u else (1000 if u in ("k","km") else 1))))
    _rs = _rest_seconds(t)   # v64.9.1: minutes or seconds, number-first or word-first
    if _rs: p["restSeconds"] = _rs
    m = re.search(r"(\d+)\s*min(?:ute)?s?\s*(?:t\b|tempo)", t)
    if m: p["durationSeconds"] = int(m.group(1)) * 60
    _pi = _pct_intensity(text)   # v64.9.1: one helper; ranges, effort-only %
    if _pi: p["intensity"] = _pi
    return p
# Cell TYPE keywords: first line of a cell may start with e.g. "SWIM — Easy aerobic".
# Keyword (any case) → sessionType. Checked before the text heuristics below.
_TYPE_KEYWORDS = [
    ("swim",         "swim"),
    ("bike",         "bike"),
    ("ride",         "bike"),
    ("row",          "row"),
    ("erg",          "row"),
    ("conditioning", "conditioning"),
    ("wod",          "conditioning"),
    ("strength",     "strength"),
    ("lift",         "strength"),
    ("rest",         "rest"),
    ("note",         "rest"),          # the app has no "note" type; a NOTE cell is a rest day with text
    ("race",         "run"),
    ("run",          "run"),
]
_TYPE_RE = re.compile(r"^\s*([a-z]+)\s*(?:—|–|-|:)", re.I)


def _link_ts(row):
    """ISO date for an integration link row; tolerant of epoch ints or ISO strings under several names."""
    if not row: return ""
    for k in ("connectedAt", "linkedAt", "createdAt", "updatedAt"):
        v = row.get(k)
        if v in (None, ""): continue
        try:
            if isinstance(v, numbers.Number) or (isinstance(v, str) and v.isdigit()):
                return datetime.datetime.utcfromtimestamp(int(v)).date().isoformat()
            return str(v)[:10]
        except Exception:
            return str(v)
    return ""

def stype_bench(text):
    t = text.strip().lower()
    m = re.fullmatch(r"([\w/ .]+?)\s*(?:tt|time trial)", t)
    if m: return "timeTrial", norm_ref(t)
    # v64.9: a time-trial line inside a bigger cell ("TEST: 5k TT", "RUN - Baseline 5k TT", "warm up\n5k TT")
    for _ln in t.split("\n"):
        if "@" in _ln or "%" in _ln or "pace" in _ln or " at " in f" {_ln} ": continue
        _mm = _TT_LINE_RE.search(_ln)
        if _mm:
            _ref = BENCH_MAP.get(_mm.group(1))
            if _ref in TT_DISTANCE_M: return "timeTrial", _ref
    # v60: explicit TYPE keyword on the first line wins
    first = t.split("\n", 1)[0]
    km = _TYPE_RE.match(first)
    if km:
        kw = km.group(1).lower()
        for k, st in _TYPE_KEYWORDS:
            if kw == k:
                if st == "run":
                    break          # fall through to tempo/strength heuristics
                return st, None
    if "tempo" in t or re.search(r"\bmin\s+t\b|\bt\s*@", t): return "tempo", None
    if re.search(r"squat|deadlift|\bpress|bench(?!mark)", t): return "strength", None   # v64.10.2
    return "run", None
def athlete_title(category, label, session_type, raw_text=""):
    """Athlete-facing name: no week numbers. Coach dashboard shows weekNumber separately."""
    cat = (category or "").lower()
    lab = (label or "").strip()
    low = (raw_text or "").lower()
    if session_type == "strength" or cat == "strength":
        for lift in ("Back Squat", "Strict Press", "Bench Press", "Deadlift"):
            if lift.lower() in low:
                return f"{lift.split()[-2] if lift != 'Deadlift' else 'Deadlift'} Day" if False else f"{lift} Day"
        return "Strength Day"
    if cat == "swim":
        import re as _re
        m = _re.match(r"day\s*(\d+)", lab, _re.I)
        return f"Swim {m.group(1)}" if m else (f"Swim \u00b7 {lab}" if lab else "Swim")
    if cat in ("run", ""):
        # v60.1: name by the resolved type so a BIKE/SWIM/ROW cell in a run plan isn't called a run
        word = {"swim": "Swim", "bike": "Bike", "row": "Row", "rest": "Rest", "conditioning": "WOD",
                "timeTrial": "Time Trial"}.get(session_type, "Run")   # v64.8
        return f"Today's {word} \u00b7 {lab}" if lab and not lab.lower().startswith("day") else f"Today's {word}"
    if cat == "conditioning":
        import re as _re
        m = _re.match(r"day\s*(\d+)", lab, _re.I)
        return f"WOD {m.group(1)}" if m else "Today's WOD"
    return lab or "Training"

def parse_plan_csv(csv_text, category=None):
    rows = list(csv.reader(io.StringIO(csv_text.replace("\r\n","\n").replace("\r","\n"))))
    cmap, floating, sessions, week = None, False, [], 0
    for row in rows:
        if not any(c.strip() for c in row): continue
        if is_header(row):
            cmap, floating = colmap(row)
            cmap = [(ci, wd, label, k) for k, (ci, wd, label, off) in enumerate(sorted(cmap, key=lambda x: x[0]))]
            continue
        if cmap is None: continue
        week += 1
        for (ci, wd, label, off) in cmap:
            cell = row[ci].strip() if ci < len(row) else ""
            if not cell or cell.lower() == "rest": continue
            parts = [p.strip() for p in re.split(r"\n\s*\+\+\+\s*\n", cell) if p.strip()]
            for pi, part in enumerate(parts):
                st, bench = stype_bench(part)
                lab = label if len(parts) == 1 else f"{label} \u00b7 {pi + 1}"
                s = {"weekNumber": week, "dayOffset": (week - 1) * 7 + off,
                     "title": athlete_title(None, lab, st, part), "coachTitle": f"Week {week} \u00b7 {lab}", "sessionType": st,
                     "rawText": part, "prescriptions": parse_cell_multi(part, category)}
                if not floating: s["weekday"] = wd
                if bench: s["establishesBenchmark"] = bench
                sessions.append(s)
    return sessions, week, floating
def write_plan(title, category, author, publish, csv_text):
    if "swim" in title.lower() and not category: category = "swim"
    sessions, weeks, floating = parse_plan_csv(csv_text, category)
    if not sessions: return None, "no sessions parsed - check header row"
    plan_id = str(uuid.uuid4())
    meta = {"PK": f"PLAN#{plan_id}", "SK": "META", "itemType": "PLAN", "planId": plan_id,
            "title": title, "author": author, "category": category or "run",
            "durationWeeks": weeks, "isFloatingSchedule": floating,
            "isPublished": bool(publish), "version": 1,
            "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()}
    if publish:
        meta["GSI1PK"] = "MARKETPLACE"; meta["GSI1SK"] = f"PLAN#{title}"
    with TABLE.batch_writer() as bw:
        bw.put_item(Item=meta)
        for s in sessions:
            if s.get("sessionType") in (None, "run") and category in ("swim", "conditioning", "strength"):
                s["sessionType"] = category if category != "conditioning" else "conditioning"
            _mv = {"swim": "Swim", "strength": "Strength", "conditioning": "Conditioning"}.get(category)
            if _mv:
                for _p in s.get("prescriptions", []):
                    if _p.get("movement") in (None, "Run"): _p["movement"] = _mv
            s["title"] = athlete_title(category, s.get("coachTitle","").split("\u00b7")[-1].strip() if s.get("coachTitle") else "", s.get("sessionType"), s.get("rawText",""))
            bw.put_item(Item={"PK": f"PLAN#{plan_id}",
                              "SK": f"SESSION#{s['dayOffset']:04d}#{uuid.uuid4()}",
                              "itemType": "SESSION", **s})
    return {"planId": plan_id, "weeks": weeks, "sessions": len(sessions),
            "floating": floating}, None

# ---------- plan/session helpers ----------
def load_plan(plan_id):
    r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"PLAN#{plan_id}"))
    items = r.get("Items", [])
    meta = next((i for i in items if i["SK"] == "META"), None)
    sessions = sorted((i for i in items if i["SK"].startswith("SESSION#")), key=lambda i: i["SK"])
    return meta, sessions

def _sched_all(user_sub, frm=None, to=None):
    """v65.4: every SCHED# row for the athlete (optionally between two dates), across all DynamoDB pages."""
    cond = Key("PK").eq(f"USER#{user_sub}")
    cond = cond & (Key("SK").between(f"SCHED#{frm}", f"SCHED#{to}#zzzz") if frm and to
                   else Key("SK").begins_with("SCHED#"))
    rows, lek, pages = [], None, 0
    while True:
        kw = {"KeyConditionExpression": cond}
        if lek: kw["ExclusiveStartKey"] = lek
        r = TABLE.query(**kw); rows += r.get("Items", []); lek = r.get("LastEvaluatedKey"); pages += 1
        if not lek: break
    if pages > 1: print(f"[v65.4] SCHED# query for {user_sub[:8]} took {pages} pages ({len(rows)} rows)")
    return rows

def _sched_q(user_sub, frm, to):
    items = _sched_all(user_sub, frm, to)
    return items, len(items)

def _move(user_sub, sk, new_date):
    old = TABLE.get_item(Key={"PK": f"USER#{user_sub}", "SK": sk}).get("Item")
    if not old: return None
    new_sk = f"SCHED#{new_date}#{old['SK'].split('#')[-1]}"
    old["SK"] = new_sk; old["scheduledDate"] = new_date; old["userMoved"] = True
    TABLE.put_item(Item=old)
    TABLE.delete_item(Key={"PK": f"USER#{user_sub}", "SK": sk})
    return new_sk

def materialize(user_sub, plan_id, start_str, chosen, coach_managed, coach_sub=None, txn_id=None, product_id=None):
    meta, sessions = load_plan(plan_id)
    if not meta or not sessions: return None, "plan not found"
    start = datetime.date.fromisoformat(start_str)
    floating = bool(meta.get("isFloatingSchedule"))
    enroll_id = str(uuid.uuid4())
    dated = []
    if floating:
        weeks = {}
        for s in sessions: weeks.setdefault(int(s["weekNumber"]), []).append(s)
        K = max(len(v) for v in weeks.values())
        slots = [int(w) for w in (chosen or [])]   # ORDERED
        if len(slots) != K: slots = [2 + (i * 7) // K for i in range(K)]
        anchor = _first_on_or_after(start, slots[0])
        for w, ss in weeks.items():
            for idx, s in enumerate(sorted(ss, key=lambda x: x["SK"])):
                slot = slots[min(idx, K - 1)]
                dated.append((anchor + datetime.timedelta(days=(w - 1) * 7 + ((slot - slots[0]) % 7)), s))
    else:
        for s in sessions:
            dated.append((start + datetime.timedelta(days=int(s["dayOffset"])), s))
    enroll = {"PK": f"USER#{user_sub}", "SK": f"ENROLLMENT#{enroll_id}", "itemType": "ENROLLMENT",
              "enrollmentId": enroll_id, "planId": plan_id, "planTitle": meta.get("title",""),
              "startDate": start_str, "status": "active", "coachManaged": coach_managed,
              "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()}
    if txn_id: enroll["transactionId"] = txn_id
    if product_id: enroll["productId"] = product_id
    if coach_sub:
        enroll["GSI1PK"] = f"COACH#{coach_sub}"
        enroll["GSI1SK"] = f"ATHLETE#{user_sub}#ENROLLMENT#{enroll_id}"
    with TABLE.batch_writer() as bw:
        bw.put_item(Item=enroll)
        for d, s in dated:
            bw.put_item(Item={"PK": f"USER#{user_sub}", "SK": f"SCHED#{d.isoformat()}#{uuid.uuid4()}",
                "itemType": "SCHED", "enrollmentId": enroll_id, "planId": plan_id,
                "planTitle": meta.get("title",""), "scheduledDate": d.isoformat(),
                "title": s.get("title",""), "sessionType": s.get("sessionType","other"),
                "rawText": s.get("rawText",""), "weekNumber": s.get("weekNumber",0),
                "prescriptions": s.get("prescriptions",[]),
                "coachManaged": coach_managed, "logStatus": "pending"})
    return {"enrollmentId": enroll_id, "sessionsCreated": len(dated),
            "firstSession": min(d for d,_ in dated).isoformat()}, None

# ---------- v64.4 EDIT SCHEDULE ----------
def _enrollment_sched_rows(user_sub, enrollment_id):
    rows, lek = [], None
    while True:
        kw = {"KeyConditionExpression": Key("PK").eq(f"USER#{user_sub}") & Key("SK").begins_with("SCHED#"),
              "FilterExpression": Attr("enrollmentId").eq(enrollment_id)}
        if lek: kw["ExclusiveStartKey"] = lek
        q = TABLE.query(**kw); rows += q.get("Items", []); lek = q.get("LastEvaluatedKey")
        if not lek: break
    return rows

def _sub_row_for(user_sub, enrollment_id):
    r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{user_sub}") & Key("SK").begins_with("SUB#"))
    for it in r.get("Items", []):
        if it.get("enrollmentId") == enrollment_id: return it
    return None

def _week_key(row):
    return int(row.get("deliveredWeek") or row.get("weekNumber") or 0)

def _schedule_info(user_sub, enrollment_id):
    """What the app needs to show the editor."""
    enr = TABLE.get_item(Key={"PK": f"USER#{user_sub}", "SK": f"ENROLLMENT#{enrollment_id}"}).get("Item")
    if not enr: return None, "enrollment not found"
    meta, sessions = load_plan(enr["planId"])
    if not meta: return None, "plan not found"
    floating = bool(meta.get("isFloatingSchedule"))
    weeks = {}
    for x in sessions: weeks.setdefault(int(x["weekNumber"]), []).append(x)
    K = max((len(v) for v in weeks.values()), default=0)
    sub = _sub_row_for(user_sub, enrollment_id)
    slots = [int(w) for w in ((sub or {}).get("chosenWeekdays") or enr.get("chosenWeekdays") or [])]
    rows = _enrollment_sched_rows(user_sub, enrollment_id)
    today = _today()
    future = [r for r in rows if (r.get("scheduledDate") or "") > today.isoformat()]
    if not slots and future:
        # infer from the first fully-future week, in session order
        by_week = {}
        for r in future: by_week.setdefault(_week_key(r), []).append(r)
        if by_week:
            w = min(by_week); ws = sorted(by_week[w], key=lambda r: r["SK"])
            slots = [datetime.date.fromisoformat(r["scheduledDate"]).isoweekday() % 7 + 1 for r in ws]
    movable = [r for r in future if r.get("logStatus") not in ("complete", "missed")
               and not r.get("logPieceResults") and not r.get("photoKeys") and not int(r.get("commentCount") or 0)]
    first_editable = None
    if movable:
        by_week = {}
        for r in rows: by_week.setdefault(_week_key(r), []).append(r)
        for w in sorted(by_week):
            if all((r.get("scheduledDate") or "") > today.isoformat() for r in by_week[w]):
                first_editable = min(r["scheduledDate"] for r in by_week[w]); break
    return {"enrollmentId": enrollment_id, "planTitle": enr.get("planTitle", ""), "floating": floating,
            "sessionsPerWeek": K, "chosenWeekdays": slots, "firstEditableDate": first_editable,
            "futureSessions": len(future), "movableSessions": len(movable)}, None

def _reschedule_enrollment(user_sub, enrollment_id, new_slots):
    info, err = _schedule_info(user_sub, enrollment_id)
    if err: return None, err
    if not info["floating"]: return None, "this plan has a fixed schedule"
    K = info["sessionsPerWeek"]
    slots = [int(w) for w in new_slots or []]
    if len(slots) != K or any(w < 1 or w > 7 for w in slots) or len(set(slots)) != K:
        return None, f"pick {K} different days"
    rows = _enrollment_sched_rows(user_sub, enrollment_id)
    today_iso = _today().isoformat()
    by_week = {}
    for r in rows: by_week.setdefault(_week_key(r), []).append(r)
    future_weeks = sorted(w for w, rs in by_week.items() if all((r.get("scheduledDate") or "") > today_iso for r in rs))
    if not future_weeks: return None, "nothing left to move — every remaining week has already started"
    w0 = future_weeks[0]
    old_first = datetime.date.fromisoformat(min(r["scheduledDate"] for r in by_week[w0]))
    # new anchor: the first occurrence of the new first weekday on/after Monday of old_first's week, but never in the past
    monday = old_first - datetime.timedelta(days=old_first.weekday())
    anchor = _first_on_or_after(monday, slots[0])
    if anchor.isoformat() <= today_iso: anchor = _first_on_or_after(_today() + datetime.timedelta(days=1), slots[0])
    moved, kept = 0, 0
    with TABLE.batch_writer() as bw:
        for w in future_weeks:
            ws = sorted(by_week[w], key=lambda r: r["SK"])
            for idx, r in enumerate(ws):
                if r.get("logStatus") in ("complete", "missed") or r.get("logPieceResults") or r.get("photoKeys") or int(r.get("commentCount") or 0):
                    kept += 1; continue
                slot = slots[min(idx, K - 1)]
                d = anchor + datetime.timedelta(days=(w - w0) * 7 + ((slot - slots[0]) % 7))
                if d.isoformat() == r.get("scheduledDate"): continue
                uid = r["SK"].split("#")[-1]
                new = dict(r); new["SK"] = f"SCHED#{d.isoformat()}#{uid}"; new["scheduledDate"] = d.isoformat()
                new["rescheduledFrom"] = r.get("scheduledDate"); new["rescheduledAt"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
                bw.delete_item(Key={"PK": r["PK"], "SK": r["SK"]}); bw.put_item(Item=new); moved += 1
    TABLE.update_item(Key={"PK": f"USER#{user_sub}", "SK": f"ENROLLMENT#{enrollment_id}"},
                      UpdateExpression="SET chosenWeekdays = :s", ExpressionAttributeValues={":s": slots})
    sub = _sub_row_for(user_sub, enrollment_id)
    if sub:
        TABLE.update_item(Key={"PK": sub["PK"], "SK": sub["SK"]}, UpdateExpression="SET chosenWeekdays = :s",
                          ExpressionAttributeValues={":s": slots})
    print(f"v64.4 reschedule {enrollment_id} -> {slots}: moved={moved} kept={kept} fromWeek={w0} anchor={anchor}")
    return {"ok": True, "moved": moved, "kept": kept, "fromWeek": w0, "firstNewDate": anchor.isoformat(), "chosenWeekdays": slots}, None

# ---------- SUBSCRIPTIONS ----------
def deliver_sub_weeks(user_sub, sub, n_weeks=4):
    """Deliver the next n delivered-weeks, looping content. Returns count of sessions written."""
    meta, sessions = load_plan(sub["planId"])
    if not meta or not sessions: return 0
    weeks_map = {}
    for s in sessions: weeks_map.setdefault(int(s["weekNumber"]), []).append(s)
    total = max(weeks_map.keys())
    floating = bool(meta.get("isFloatingSchedule"))
    anchor = datetime.date.fromisoformat(sub["anchorDate"])
    slots = [int(w) for w in sub.get("chosenWeekdays", []) or []]   # ORDERED
    if floating and not slots:
        K = max(len(v) for v in weeks_map.values())
        slots = [2 + (i * 7) // K for i in range(K)]
    done = int(sub.get("weeksDelivered", 0))
    written = 0
    with TABLE.batch_writer() as bw:
        for d_week in range(done + 1, done + 1 + n_weeks):
            if sub.get("raceDate") and d_week > total: break
            content_week = ((d_week - 1) % total) + 1
            cw = sorted(weeks_map.get(content_week, []), key=lambda x: x["SK"])
            for idx, s in enumerate(cw):
                if floating:
                    slot = slots[min(idx, len(slots) - 1)]
                    d = anchor + datetime.timedelta(days=(d_week - 1) * 7 + ((slot - slots[0]) % 7))
                else:
                    off_in_week = int(s["dayOffset"]) % 7
                    d = anchor + datetime.timedelta(days=(d_week - 1) * 7 + off_in_week)
                bw.put_item(Item={"PK": f"USER#{user_sub}",
                    "SK": f"SCHED#{d.isoformat()}#{uuid.uuid4()}",
                    "itemType": "SCHED", "enrollmentId": sub["enrollmentId"],
                    "planId": sub["planId"], "planTitle": meta.get("title",""),
                    "scheduledDate": d.isoformat(),
                    "title": s.get("title",""), "sessionType": s.get("sessionType","other"),
                    "rawText": s.get("rawText",""), "weekNumber": content_week,
                    "deliveredWeek": d_week,
                    "prescriptions": s.get("prescriptions",[]),
                    "coachManaged": bool(sub.get("coachManaged", False)),
                    "logStatus": "pending"})
                written += 1
    new_done = min(done + n_weeks, total) if sub.get("raceDate") else done + n_weeks
    if sub.get("raceDate") and new_done >= total:
        TABLE.update_item(Key={"PK": f"USER#{user_sub}", "SK": sub["SK"]},
            UpdateExpression="SET weeksDelivered = :w, autoRenew = :f",
            ExpressionAttributeValues={":w": new_done, ":f": False})
    else:
        TABLE.update_item(Key={"PK": f"USER#{user_sub}", "SK": sub["SK"]},
            UpdateExpression="SET weeksDelivered = :w",
            ExpressionAttributeValues={":w": new_done})
    return written

def create_subscription(user_sub, plan_id, start_str, chosen, coach_managed=False, coach_sub=None, race_date=None, race_name=None, txn_id=None, product_id=None):
    meta, _ = load_plan(plan_id)
    if not meta: return None, "plan not found"
    if meta.get("accessModel") != "subscription":
        return None, "plan is not a subscription plan"
    existing = TABLE.get_item(Key={"PK": f"USER#{user_sub}", "SK": f"SUB#{plan_id}"}).get("Item")
    if existing and existing.get("status") == "active":
        return None, "already subscribed"
    start = datetime.date.fromisoformat(start_str)
    floating = bool(meta.get("isFloatingSchedule"))
    slots = [int(w) for w in (chosen or [])]   # ORDERED: slot i = plan Day i+1
    anchor = _first_on_or_after(start, slots[0]) if (floating and slots) else start
    enroll_id = str(uuid.uuid4())
    period_end = (_today() + datetime.timedelta(days=28)).isoformat()
    if txn_id and product_id:   # v65.3: Apple's renewal date, not a guess
        try:
            _ent = TABLE.get_item(Key={"PK": f"USER#{user_sub}", "SK": f"ENT#{product_id}"}).get("Item") or {}
            if _ent.get("expiresAt"): period_end = str(_ent["expiresAt"])[:10]
        except Exception as e: print(f"WARN: entitlement lookup for period end failed: {e}")
    sub = {"PK": f"USER#{user_sub}", "SK": f"SUB#{plan_id}", "itemType": "SUB",
           "planId": plan_id, "planTitle": meta.get("title",""),
           "status": "active", "autoRenew": True, "billingMode": "storekit" if txn_id else "test",
           "startDate": start_str, "anchorDate": anchor.isoformat(),
           "chosenWeekdays": slots, "weeksDelivered": 0,
           "currentPeriodEnd": period_end, "enrollmentId": enroll_id,
           "coachManaged": coach_managed,
           "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()}
    enroll = {"PK": f"USER#{user_sub}", "SK": f"ENROLLMENT#{enroll_id}", "itemType": "ENROLLMENT",
              "enrollmentId": enroll_id, "planId": plan_id, "planTitle": meta.get("title",""),
              "startDate": start_str, "status": "active", "coachManaged": coach_managed,
              "isSubscription": True,
              "createdAt": sub["createdAt"]}
    if txn_id:
        enroll["transactionId"] = txn_id
        sub["transactionId"] = txn_id
    if product_id:
        enroll["productId"] = product_id
        sub["productId"] = product_id
    if coach_sub:
        enroll["GSI1PK"] = f"COACH#{coach_sub}"
        enroll["GSI1SK"] = f"ATHLETE#{user_sub}#ENROLLMENT#{enroll_id}"
    if race_date:
        sub["raceDate"] = race_date; enroll["raceDate"] = race_date
        if race_name:
            sub["raceName"] = race_name; enroll["raceName"] = race_name
    TABLE.put_item(Item=sub)
    TABLE.put_item(Item=enroll)
    n = deliver_due_weeks(user_sub, sub)
    return {"planId": plan_id, "status": "active", "sessionsDelivered": n,
            "currentPeriodEnd": period_end,
            "note": "test billing mode - StoreKit replaces this in Phase C"}, None


PLAN_REQUEST_TO = "coachgreg@gregsendurancetraining.com"
PLAN_REQUEST_FROM = "GET FIT <coach@gregsendurancetraining.com>"
def _notify_plan_request(item):
    """v65.3: email the coach a custom-plan request. Failure is logged, never raised."""
    try:
        import boto3 as _b3
        who = item.get("athleteName") or item.get("username") or item["PK"].split("#", 1)[1]
        subj = f"GET FIT custom plan request — {who} — {item.get('raceType')}"
        body = (f"Athlete: {item.get('athleteName','')} ({item.get('username','')}, {item.get('email','')})\n"
                f"Sub: {item['PK'].split('#',1)[1]}\nRace type: {item.get('raceType')}\nRace date: {item.get('raceDate') or 'none yet'}\n"
                f"Sent: {item.get('createdAt')}\n\n{item.get('notes','')}\n")
        _b3.client("ses", region_name="us-east-1").send_email(Source=PLAN_REQUEST_FROM, Destination={"ToAddresses": [PLAN_REQUEST_TO]},
            Message={"Subject": {"Data": subj}, "Body": {"Text": {"Data": body}}},
            ReplyToAddresses=[item["email"]] if item.get("email") else [])
    except Exception as e:
        print(f"WARN: plan request email failed: {e}")

def _delivery_target(anchor, today, total, has_race):
    """v65.2: how many delivered-weeks should exist by today. Weeks whose Day 1 falls by this Saturday are due (the Sunday
    cadence), and week 1 is always due as soon as the subscription exists, even if its Day 1 is next week."""
    saturday = today + datetime.timedelta(days=(5 - today.weekday()) % 7)
    horizon = max(saturday, anchor + datetime.timedelta(days=6))
    target = ((horizon - anchor).days // 7) + 1
    return min(target, total) if has_race else target

def deliver_due_weeks(user_sub, sub):
    """Deliver plan-weeks whose week has arrived (through this Saturday). Returns sessions written."""
    meta, sessions = load_plan(sub["planId"])
    if not meta or not sessions: return 0
    total = max(int(s["weekNumber"]) for s in sessions)
    anchor = datetime.date.fromisoformat(sub["anchorDate"])
    target = _delivery_target(anchor, _today(), total, bool(sub.get("raceDate")))
    done = int(sub.get("weeksDelivered", 0))
    n = target - done
    if n <= 0: return 0
    w = deliver_sub_weeks(user_sub, sub, n)
    sub["weeksDelivered"] = done + n
    return w

def sweep_deliveries():
    """Daily task: renew active auto-renew subs near period end (+28d, +4 weeks); expire lapsed."""
    r = TABLE.scan(FilterExpression="itemType = :t",
                   ExpressionAttributeValues={":t": "SUB"})
    today = _today()
    renewed, expired, delivered = 0, 0, 0
    for sub in r.get("Items", []):
        user_sub = sub["PK"].split("#", 1)[1]
        pe = datetime.date.fromisoformat(sub["currentPeriodEnd"])
        if sub.get("status") == "active" and sub.get("autoRenew") and (pe - today).days <= 3:
            new_pe = (pe + datetime.timedelta(days=28)).isoformat()
            TABLE.update_item(Key={"PK": sub["PK"], "SK": sub["SK"]},
                UpdateExpression="SET currentPeriodEnd = :p",
                ExpressionAttributeValues={":p": new_pe})
            sub["currentPeriodEnd"] = new_pe
            renewed += 1
        elif sub.get("status") == "active" and not sub.get("autoRenew") and pe < today:
            TABLE.update_item(Key={"PK": sub["PK"], "SK": sub["SK"]},
                UpdateExpression="SET #s = :e",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={":e": "expired"})
            expired += 1
            sub["status"] = "expired"
        if sub.get("status") == "active":
            delivered += deliver_due_weeks(user_sub, sub)
    print(f"sweep: renewed={renewed} expired={expired} weeklySessionsDelivered={delivered}")
    return {"renewed": renewed, "expired": expired, "delivered": delivered}

# ---------- handler ----------

def notification_sweep():
    """Every 15 min: for each profile with a device + enabled, if local time is within
    the 15-min window of morningTime -> push today's sessions; eveningTime -> tomorrow's."""
    from zoneinfo import ZoneInfo
    r = TABLE.scan(FilterExpression="itemType = :t AND attribute_exists(endpointArn)",
                   ExpressionAttributeValues={":t": "PROFILE"})
    sent = 0
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    for prof in r.get("Items", []):
        if prof.get("notificationsEnabled") is False:
            continue
        try:
            tz = ZoneInfo(prof.get("tz", "America/New_York"))
        except Exception:
            tz = ZoneInfo("America/New_York")
        local = now_utc.astimezone(tz)
        user_sub = prof["PK"].split("#", 1)[1]
        def in_window(hhmm):
            if not hhmm: return False
            try: h, m = map(int, hhmm.split(":"))
            except Exception: return False
            slot = h * 60 + m
            cur = local.hour * 60 + local.minute
            return 0 <= cur - slot < 15
        def sessions_on(day):
            iso = day.isoformat()
            q = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{user_sub}") &
                            Key("SK").between(f"SCHED#{iso}", f"SCHED#{iso}#zzzz"))
            return q.get("Items", [])
        msgs = []
        if in_window(prof.get("morningTime", "06:00")):
            todays = sessions_on(local.date())
            if todays:
                titles = ", ".join(s.get("title", "workout") for s in todays[:3])
                msgs.append(("Today's training", f"{titles} — let's go!"))
        if in_window(prof.get("eveningTime")):
            tmrw = sessions_on(local.date() + datetime.timedelta(days=1))
            if tmrw:
                titles = ", ".join(s.get("title", "workout") for s in tmrw[:3])
                msgs.append(("Tomorrow's training", f"{titles} — plan ahead."))
        for title, body in msgs:
            try:
                SNS.publish(TargetArn=prof["endpointArn"],
                    MessageStructure="json",
                    Message=json.dumps({"APNS": json.dumps({"aps": {"alert": {"title": title, "body": body}, "sound": "default"}}), "APNS_SANDBOX": json.dumps({"aps": {"alert": {"title": title, "body": body}, "sound": "default"}}), "default": body}))
                sent += 1
            except SNS.exceptions.EndpointDisabledException:
                pass
    print(f"notification sweep: sent={sent}")
    return {"sent": sent}


def _notify(user_sub, title, body):
    """Push to one athlete's device if registered + enabled. Never raises."""
    try:
        prof = TABLE.get_item(Key={"PK": f"USER#{user_sub}", "SK": "PROFILE"}).get("Item") or {}
        ep = prof.get("endpointArn")
        if not ep or prof.get("notificationsEnabled") is False:
            return False
        SNS.publish(TargetArn=ep, MessageStructure="json",
            Message=json.dumps({"APNS": json.dumps({"aps": {"alert": {"title": title, "body": body}, "sound": "default"}}), "APNS_SANDBOX": json.dumps({"aps": {"alert": {"title": title, "body": body}, "sound": "default"}}), "default": body}))
        return True
    except Exception as e:
        print(f"notify skipped: {e}")
        return False


# ---------- v59 workout comments ----------
COACH_DISPLAY = os.environ.get("COACH_DISPLAY_NAME", "Coach Greg")
DEFAULT_COACH_SUB = os.environ.get("DEFAULT_COACH_SUB", "")   # v59.1: inbox for athletes with no COACH# link

def _push_data(user_sub, title, body, data, badge=None):
    """Like _notify but with custom keys (kind, sessionSK, ...) so a tap can open the session."""
    try:
        prof = TABLE.get_item(Key={"PK": f"USER#{user_sub}", "SK": "PROFILE"}).get("Item") or {}
        ep = prof.get("endpointArn")
        if not ep or prof.get("notificationsEnabled") is False: return False
        aps = {"aps": {"alert": {"title": title, "body": body}, "sound": "default"}}; aps.update(data or {})
        if badge is not None: aps["aps"]["badge"] = int(badge)   # v65.8.2
        SNS.publish(TargetArn=ep, MessageStructure="json",
            Message=json.dumps({"APNS": json.dumps(aps), "APNS_SANDBOX": json.dumps(aps), "default": body}))
        return True
    except Exception as e:
        print(f"push_data skipped: {e}"); return False

def _photo_url(key):
    """v60.3: 1-hour presigned GET for a profile photo key, or None."""
    if not key: return None
    try: return S3.generate_presigned_url("get_object", Params={"Bucket": BUCKET, "Key": key}, ExpiresIn=3600)
    except Exception as e: print(f"photo url failed: {e}"); return None

def _coach_of(athlete_sub):
    prof = TABLE.get_item(Key={"PK": f"USER#{athlete_sub}", "SK": "PROFILE"}).get("Item") or {}
    g = prof.get("GSI1PK") or ""
    coach = g.replace("COACH#", "") if g.startswith("COACH#") else None
    return (coach or DEFAULT_COACH_SUB or None), prof


# ---------- v65.8 coach chat: one comment thread per coached athlete, head row USER#<sub>/CHAT ----------
CHAT_SK = "CHAT"
CHAT_TITLE = "Message Coach Greg"

def _is_coached(prof, athlete_sub=None):
    """v65.8.1: may this athlete see and start the chat? Only when the coach turned chatEnabled on
    (dashboard toggle, or automatically when the coach messaged them first)."""
    return bool(prof.get("chatEnabled"))

def _chat_set_enabled(athlete_sub, enabled):
    """v65.8.1: flip the toggle; enabling also creates the head row so the athlete shows in Messages."""
    TABLE.update_item(Key={"PK": f"USER#{athlete_sub}", "SK": "PROFILE"}, UpdateExpression="SET chatEnabled = :e",
                      ConditionExpression="attribute_exists(SK)", ExpressionAttributeValues={":e": bool(enabled)})
    if enabled: _chat_head(athlete_sub, create=True)

def _thread_sk_ok(ssk):
    return ssk.startswith("SCHED#") or ssk == CHAT_SK

def _chat_head(athlete_sub, create=False):
    """The thread's head row. Created on first message so an empty thread costs nothing."""
    head = TABLE.get_item(Key={"PK": f"USER#{athlete_sub}", "SK": CHAT_SK}).get("Item")
    if head or not create: return head
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    head = {"PK": f"USER#{athlete_sub}", "SK": CHAT_SK, "itemType": "CHATHEAD", "title": CHAT_TITLE,
            "planTitle": "Chat", "scheduledDate": "", "createdAt": now, "commentCount": 0, "athleteUnread": 0}
    _cs, _ = _coach_of(athlete_sub)   # v65.8.1: list every thread under the coach
    if _cs: head["GSI1PK"] = f"CHAT#{_cs}"; head["GSI1SK"] = now
    TABLE.put_item(Item=head)
    return head

def _ses_send(subject, body, reply_to=None):
    import boto3 as _b3
    _b3.client("ses", region_name="us-east-1").send_email(Source=PLAN_REQUEST_FROM, Destination={"ToAddresses": [PLAN_REQUEST_TO]},
        Message={"Subject": {"Data": subject}, "Body": {"Text": {"Data": body}}},
        ReplyToAddresses=[reply_to] if reply_to else [])

def _notify_chat_email(athlete_sub, prof, text):
    """v65.8: email the coach an athlete chat message. Failure is logged, never raised."""
    try:
        who = prof.get("name") or prof.get("username") or athlete_sub
        body = (f"{who} ({prof.get('username','')}, {prof.get('email','')}) wrote in GET FIT chat:\n\n{text}\n\n"
                f"Reply from the dashboard (Inbox) or by replying to this email.\nSub: {athlete_sub}\n")
        _ses_send(f"GET FIT message from {who}", body, prof.get("email") or None)
    except Exception as e:
        print(f"WARN: [v65.8] chat email failed: {e}")

def _chat_payload(athlete_sub, head, mark_read=False):
    """What the app gets: coached flag + unread + the last line. mark_read zeroes the athlete's unread."""
    head = head or {}
    if mark_read and head:
        try:
            TABLE.update_item(Key={"PK": f"USER#{athlete_sub}", "SK": CHAT_SK}, UpdateExpression="SET athleteUnread = :z",
                              ConditionExpression="attribute_exists(SK)", ExpressionAttributeValues={":z": 0})
        except Exception as e: print(f"[v65.8] unread reset skipped: {e}")
    return {"coached": True, "unread": 0 if mark_read else int(head.get("athleteUnread") or 0),
            "lastAt": head.get("lastCommentAt"), "lastFrom": head.get("lastCommentBy"), "lastText": head.get("lastText"),
            "count": int(head.get("commentCount") or 0)}


# ---------- v66 install beacon: count installs that never create an account ----------
INSTALL_FIELDS = ("installId", "appVersion", "build", "iosVersion", "deviceModel", "locale", "ts")
_UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")

def _install_put(b):
    """Validate + write one INSTALL row. Returns (status, body)."""
    unknown = [k for k in b if k not in INSTALL_FIELDS]
    if unknown: return 400, {"error": f"unknown field: {unknown[0]}"}
    iid = str(b.get("installId") or "").strip()
    if not _UUID_RE.match(iid): return 400, {"error": "installId must be a UUID"}
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    row = {"PK": f"INSTALL#{iid.lower()}", "SK": "META", "itemType": "INSTALL", "installId": iid.lower(), "firstSeen": now,
           "GSI1PK": "INSTALL", "GSI1SK": now}
    for k in INSTALL_FIELDS[1:]:
        if k in b: row[k] = str(b[k])[:40]
    try:
        TABLE.put_item(Item=row, ConditionExpression="attribute_not_exists(PK)")
    except Exception as e:
        if "ConditionalCheckFailed" in (type(e).__name__ + str(e)): return 200, {"ok": True, "dup": True}
        raise
    return 200, {"ok": True}

def _install_link(sub, install_id):
    """v66: join install -> account. Never raises."""
    iid = str(install_id or "").strip().lower()
    if not _UUID_RE.match(iid): return False
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    try:
        TABLE.update_item(Key={"PK": f"INSTALL#{iid}", "SK": "META"}, UpdateExpression="SET linkedSub = :s, linkedAt = :t",
                          ConditionExpression="attribute_exists(PK)", ExpressionAttributeValues={":s": sub, ":t": now})
    except Exception as e:
        print(f"[v66] install link skipped ({iid[:8]}…): {type(e).__name__}"); return False
    try:
        TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"}, UpdateExpression="SET installId = :i",
                          ConditionExpression="attribute_exists(SK)", ExpressionAttributeValues={":i": iid})
    except Exception as e:
        print(f"[v66] profile installId skipped: {type(e).__name__}"); return False
    return True

def _session_uuid(session_sk):
    parts = session_sk.split("#"); return parts[-1] if len(parts) >= 3 else session_sk

def _comment_add(athlete_sub, session_sk, author, author_sub, text, session=None):
    """Append one message to a session thread. author in ('athlete','coach'). Returns the row."""
    text = (text or "").strip()[:2000]
    if not text: return None
    if session is None:
        session = _chat_head(athlete_sub, create=True) if session_sk == CHAT_SK else TABLE.get_item(Key={"PK": f"USER#{athlete_sub}", "SK": session_sk}).get("Item")   # v65.8
    if not session: return None
    coach_sub, prof = _coach_of(athlete_sub)
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    cid = uuid.uuid4().hex[:8]
    row = {"PK": f"USER#{athlete_sub}", "SK": f"CMT#{_session_uuid(session_sk)}#{now}#{cid}", "itemType": "CMT",
           "sessionSK": session_sk, "sessionTitle": session.get("coachTitle") or session.get("title", ""),
           "scheduledDate": session.get("scheduledDate", ""), "planTitle": session.get("planTitle", ""),
           "author": author, "authorSub": author_sub,
           "authorName": COACH_DISPLAY if author == "coach" else (prof.get("name") or prof.get("username") or "Athlete"),
           "text": text, "createdAt": now}
    if author == "athlete" and coach_sub:
        row["GSI1PK"] = f"CMTINBOX#{coach_sub}"; row["GSI1SK"] = now   # sits in the coach inbox until opened
    TABLE.put_item(Item=row)
    upd = "SET commentCount = if_not_exists(commentCount, :z) + :one, lastCommentAt = :t, lastCommentBy = :a"
    vals = {":z": 0, ":one": 1, ":t": now, ":a": author}
    if author == "coach":
        upd += ", athleteUnread = if_not_exists(athleteUnread, :z) + :one"
    if session_sk == CHAT_SK:   # v65.8
        upd += ", lastText = :lt"; vals[":lt"] = text[:140]
    TABLE.update_item(Key={"PK": f"USER#{athlete_sub}", "SK": session_sk}, UpdateExpression=upd, ExpressionAttributeValues=vals)
    # notify the other side
    if session_sk == CHAT_SK:   # v65.8 chat: no session label, kind=chat, email the coach
        data = {"kind": "chat", "sessionSK": CHAT_SK, "athleteSub": athlete_sub}
        if author == "athlete":
            if coach_sub: _push_data(coach_sub, f"{row['authorName']} messaged you", text[:120], data)
            _notify_chat_email(athlete_sub, prof, text)
        else:
            if not prof.get("chatEnabled"):   # v65.8.1: the coach writing first turns the chat on
                try: _chat_set_enabled(athlete_sub, True)
                except Exception as e: print(f"[v65.8.1] auto-enable failed: {e}")
            _badge = int((_chat_head(athlete_sub) or {}).get("athleteUnread") or 1)   # v65.8.2: icon badge = unread chat
            _push_data(athlete_sub, COACH_DISPLAY, text[:120], data, badge=_badge)
        return row
    label = f"{row['sessionTitle']} · {row['scheduledDate']}"
    data = {"kind": "comment", "sessionSK": session_sk, "athleteSub": athlete_sub}
    if author == "athlete" and coach_sub:
        _push_data(coach_sub, f"{row['authorName']} commented", f"{label}: {text[:120]}", data)
    elif author == "coach":
        _push_data(athlete_sub, f"{COACH_DISPLAY} replied", f"{label}: {text[:120]}", data)
    return row

def _comment_thread(athlete_sub, session_sk):
    r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{athlete_sub}") &
                    Key("SK").begins_with(f"CMT#{_session_uuid(session_sk)}#"))
    out = []
    for c in r.get("Items", []):
        out.append({k: c.get(k) for k in ("SK", "author", "authorName", "text", "createdAt", "readByCoachAt", "readByAthleteAt")})
    return out, r.get("Items", [])


def _race_start(plan_id, race_date, chosen=None):
    meta, sessions = load_plan(plan_id)
    if not meta or not sessions: return None, "plan not found"
    race = datetime.date.fromisoformat(race_date)
    if not meta.get("isFloatingSchedule"):
        max_off = max(int(s["dayOffset"]) for s in sessions)
        return (race - datetime.timedelta(days=max_off)).isoformat(), None
    weeks = {}
    for s in sessions: weeks.setdefault(int(s["weekNumber"]), []).append(s)
    W = max(weeks.keys()); K = max(len(v) for v in weeks.values())
    slots = [int(w) for w in (chosen or [])]
    if len(slots) != K: slots = [2 + (i * 7) // K for i in range(K)]
    rd = ((race.weekday() + 1) % 7) + 1
    final = race - datetime.timedelta(days=(rd - slots[-1]) % 7)
    start = final - datetime.timedelta(days=(W - 1) * 7 + ((slots[-1] - slots[0]) % 7))
    return start.isoformat(), None

# ---------- v65.7 (2026-12-28): time-trial benchmark guard — activity outside 98-110% of the test distance
#            never writes a benchmark from a prefilled/moving-time log; athlete-entered (timeSource=entered) wins ----------
# ---------- v64.5 time trials write their benchmark ----------
# Logging a session typed timeTrial saves a BENCH row, so plan paces written as
# "@ N% of 5k TT" resolve to a real pace. Additive and non-fatal: a failure here
# never blocks the log itself.
TT_DISTANCE_M = {"5K Time Trial": 5000.0, "10K": 10000.0, "1 Mile": 1609.344,
                 "Half Marathon": 21097.5, "10 Mile": 16093.44}
_TT_LAP_RE = re.compile(r"\((\d+(?:\.\d+)?)\s*m\)\s*:\s*(\d{1,3}):(\d{2})(?::(\d{2}))?")
_TT_CLOCK_RE = re.compile(r"(?<![\d:.])(\d{1,3}):(\d{2})(?::(\d{2}))?(?![\d:])")

def _tt_clock(a, b, c):
    """('24','29','') -> 1469 ; ('1','02','30') -> 3750."""
    if c not in (None, ""): return int(a) * 3600 + int(b) * 60 + int(c)
    return int(a) * 60 + int(b)

def _tt_seconds(target_m, result_text, time_seconds, suggestion):
    """Time for exactly target_m metres. Returns (seconds, how) or (None, why).
    Order: logged laps (scaled to the exact distance when the run was 98-110% of it),
    the logged time field, a single clock time in the result text, the attached Strava run."""
    lo, hi = target_m * 0.98, target_m * 1.10
    text = str(result_text or "")
    secs, how = None, "no usable time on the log"
    laps = _TT_LAP_RE.findall(text)
    if laps:
        dist = sum(float(d) for d, _a, _b, _c in laps)
        tot = sum(_tt_clock(a, b, c) for _d, a, b, c in laps)
        if tot > 0 and lo <= dist <= hi:
            secs, how = int(round(tot * target_m / dist)), f"logged {int(round(dist))}m in {tot}s, scaled"
    if secs is None:
        try: ts = int(time_seconds) if time_seconds else 0
        except Exception: ts = 0
        if ts > 0: secs, how = ts, "logged time"
    if secs is None and not laps:
        clocks = _TT_CLOCK_RE.findall(text)
        if len(clocks) == 1:
            secs, how = _tt_clock(*clocks[0]), "time in result text"
    if secs is None:
        sg = suggestion if isinstance(suggestion, dict) else {}
        try: d = float(sg.get("distanceMeters") or 0); t = int(sg.get("movingTimeSeconds") or 0)
        except Exception: d, t = 0.0, 0
        if t > 0 and lo <= d <= hi:
            secs, how = int(round(t * target_m / d)), f"Strava {int(round(d))}m in {t}s, scaled"
    if secs is None: return None, how
    per_km = secs / (target_m / 1000.0)
    if per_km < 150 or per_km > 600:      # faster than 2:30/km or slower than 10:00/km
        return None, f"implausible time {secs}s ({how})"
    return secs, how

def _bench_num(v):
    try: return float(v)
    except Exception: return None

def _bench_twins(user_sub, movement, date_iso, value, only_origin=None, exclude_origin=None):
    """v64.7: BENCH rows for the same movement dated within 2 days and valued within 3%
    (any value when `value` is unknown). The app uses the same rule to treat two rows as one benchmark."""
    try: d0 = datetime.date.fromisoformat(str(date_iso)[:10])
    except Exception: return []
    v0 = _bench_num(value)
    r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{user_sub}") &
                    Key("SK").begins_with(f"BENCH#{movement}#"))
    out = []
    for it in r.get("Items", []):
        try: d = datetime.date.fromisoformat(str(it.get("dateISO") or str(it["SK"]).rsplit("#", 1)[-1])[:10])
        except Exception: continue
        if abs((d - d0).days) > 2: continue
        v = _bench_num(it.get("value"))
        if v0 is not None and v0 > 0 and (v is None or abs(v - v0) / v0 > 0.03): continue
        if only_origin is not None and it.get("origin") != only_origin: continue
        if exclude_origin is not None and it.get("origin") == exclude_origin: continue
        out.append(it)
    return out

def _tt_benchmark(user_sub, session_sk, b):
    """Called after POST /logs has saved. Returns the benchmark written, or None. Never raises."""
    try:
        if b.get("status", "complete") != "complete": return None
        s = TABLE.get_item(Key={"PK": f"USER#{user_sub}", "SK": session_sk}, ConsistentRead=True).get("Item") or {}
        _raw_st, _raw_bench = stype_bench(str(s.get("rawText") or ""))
        # v64.6: a bare "5k TT" cell counts whatever type the session was saved with
        if s.get("sessionType") != "timeTrial" and _raw_st != "timeTrial": return None
        movement = s.get("establishesBenchmark") or _raw_bench
        target = TT_DISTANCE_M.get(movement or "")
        if not target:
            print(f"[v64.5] time trial with no known distance ({movement!r}) {session_sk} sub {user_sub}")
            return None
        _sg = s.get("stravaSuggestion") if isinstance(s.get("stravaSuggestion"), dict) else {}   # v65.7 guard
        try: _sd = float(_sg.get("distanceMeters") or 0); _smt = int(_sg.get("movingTimeSeconds") or 0)
        except Exception: _sd, _smt = 0.0, 0
        _ts = str(b.get("timeSource") or "").strip().lower()
        try: _lt = int(b.get("logTimeSeconds") or s.get("logTimeSeconds") or 0)
        except Exception: _lt = 0
        if _sd > 0 and not (target * 0.98 <= _sd <= target * 1.10) and _ts not in ("entered", "prefilled-laps"):
            _looks_prefilled = (_smt > 0 and abs(_lt - _smt) <= 2)   # the whole activity's time was used as the test time
            if _looks_prefilled:
                print(f"WARN: [v65.7] no benchmark written: attached activity {_sg.get('activityId')} is {int(round(_sd))}m vs "
                      f"{int(target)}m target, logged time {_lt}s = activity moving time (timeSource={_ts or 'absent'}) {session_sk} sub {user_sub}")
                return None
        secs, how = _tt_seconds(target, s.get("logResultText"), s.get("logTimeSeconds"), s.get("stravaSuggestion"))
        if not secs:
            print(f"[v64.5] no benchmark written: {how} {session_sk} sub {user_sub}")
            return None
        date_iso = str(s.get("scheduledDate") or _today().isoformat())[:10]
        key = {"PK": f"USER#{user_sub}", "SK": f"BENCH#{movement}#{date_iso}"}
        old = TABLE.get_item(Key=key).get("Item")
        if old and old.get("origin") != "timeTrialLog":
            # entered by the athlete or the coach for that day: theirs wins
            print(f"[v64.5] kept existing benchmark {key['SK']} sub {user_sub}")
            return None
        _theirs = _bench_twins(user_sub, movement, date_iso, secs, exclude_origin="timeTrialLog")   # v64.7
        if _theirs:
            print(f"[v64.7] kept existing benchmark {_theirs[0]['SK']} (same result, nearby date) sub {user_sub}")
            return None
        TABLE.put_item(Item={**key, "itemType": "BENCH", "movement": movement, "kind": "timeTrial",
            "value": secs, "unit": "sec", "enteredValue": None, "enteredReps": None,
            "dateISO": date_iso, "source": "app", "origin": "timeTrialLog", "sessionSK": session_sk,
            "timeSource": (_ts or "legacy"),   # v65.7
            "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()})
        print(f"[v64.5] benchmark {movement} {date_iso} = {secs}s ({how}) sub {user_sub}")
        return {"movement": movement, "dateISO": date_iso, "value": secs, "unit": "sec"}
    except Exception as e:
        print(f"[v64.5] time-trial benchmark failed (non-fatal): {e}")
        return None


# ---------- v65 billing ----------
BUNDLE_ID = os.environ.get("APP_BUNDLE_ID", "com.gregnieratka.GET-FIT")
APP_APPLE_ID = int(os.environ.get("APP_APPLE_ID", "6794333721"))
_ASL_OK = False
try:
    from appstoreserverlibrary.signed_data_verifier import SignedDataVerifier
    from appstoreserverlibrary.models.Environment import Environment as _ASLEnv
    _ASL_OK = True
    print("asl: ok")
except Exception as _asl_e:   # layer missing: billing routes answer 503, everything else unaffected
    print(f"asl: import failed: {_asl_e}")

def _enum(x): return getattr(x, "value", x)
def _now_ms(): return int(datetime.datetime.now(datetime.timezone.utc).timestamp() * 1000)
def _iso_now(): return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
def _ms_iso(ms):
    try: return datetime.datetime.fromtimestamp(int(ms) / 1000, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception: return None

_ROOTS = None
def _apple_roots():
    global _ROOTS
    if _ROOTS is None:
        _ROOTS = []
        d = "/opt/apple-roots"
        if os.path.isdir(d):
            for fn in sorted(os.listdir(d)):
                if fn.endswith(".cer"):
                    with open(os.path.join(d, fn), "rb") as fh: _ROOTS.append(fh.read())
    return _ROOTS

_VERIFIERS = {}
def _verifier(env):
    if env not in _VERIFIERS:
        _e = {"Production": _ASLEnv.PRODUCTION, "Sandbox": _ASLEnv.SANDBOX}[env]
        _VERIFIERS[env] = SignedDataVerifier(_apple_roots(), True, _e, BUNDLE_ID, APP_APPLE_ID)
    return _VERIFIERS[env]

def _asl_verify(jws, kind):
    """Verify an Apple-signed JWS (StoreKit transaction or notification payload). Returns (decoded, env) or (None, reason)."""
    if not _ASL_OK: return None, "verifier unavailable"
    last = None
    for env in ("Production", "Sandbox"):
        try:
            v = _verifier(env)
            out = v.verify_and_decode_signed_transaction(jws) if kind == "transaction" else v.verify_and_decode_notification(jws)
            return out, env
        except Exception as e:
            last = e
    print(f"asl verify failed ({kind}): {type(last).__name__}: {last}")
    return None, "bad signature"

def _billing_config():
    try:
        it = TABLE.get_item(Key={"PK": "CONFIG", "SK": "BILLING"}).get("Item") or {}
    except Exception as e:
        print(f"billing config read failed, assuming free: {e}"); it = {}
    return {"mode": "paid" if it.get("mode") == "paid" else "free", "minPaidBuild": int(it.get("minPaidBuild") or 28), "config": it}
def _billing_mode(): return _billing_config()["mode"]
def _app_build(event):
    try:
        h = {str(k).lower(): v for k, v in ((event or {}).get("headers") or {}).items() if k}
        return int(str(h.get("x-app-build") or "0").strip() or 0)
    except Exception: return 0
def _effective_mode(event):
    """v65.1: paid only for builds that know how to pay. Unknown build (0) is treated as old."""
    c = _billing_config()
    if c["mode"] != "paid": return "free", c
    return ("paid" if _app_build(event) >= c["minPaidBuild"] else "free"), c

def _ent_clean(e):
    return {k: e.get(k) for k in ("productId", "status", "expiresAt", "expiresAtMs", "environment", "source", "updatedAt", "originalTransactionId", "transactionId") if k in e}

def _entitlements(sub):
    r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") & Key("SK").begins_with("ENT#"))
    out = []
    for e in r.get("Items", []):
        if e.get("status") == "active" and int(e.get("expiresAtMs") or 0) <= _now_ms():
            e["status"] = "expired"   # lazily expired; the row is corrected on the next Apple event
        out.append(e)
    return out

def _active_entitlement(sub, product_id):
    e = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": f"ENT#{product_id}"}).get("Item")
    return e if e and e.get("status") == "active" and int(e.get("expiresAtMs") or 0) > _now_ms() else None

def _ent_from_txn(sub, t, source):
    """Upsert the entitlement row from a verified JWSTransactionDecodedPayload. Returns the row."""
    exp = int(t.expiresDate or 0); revoked = bool(t.revocationDate)
    status = "revoked" if revoked else ("active" if exp > _now_ms() else "expired")
    key = {"PK": f"USER#{sub}", "SK": f"ENT#{t.productId}"}
    prev = TABLE.get_item(Key=key).get("Item") or {}
    if prev and not revoked and int(prev.get("expiresAtMs") or 0) > exp and prev.get("status") == "active":
        return prev   # an older transaction arrived late; keep the newer entitlement
    item = {**key, "itemType": "entitlement", "productId": t.productId, "status": status,
            "originalTransactionId": str(t.originalTransactionId), "transactionId": str(t.transactionId),
            "expiresAtMs": exp, "expiresAt": _ms_iso(exp), "purchasedAt": _ms_iso(t.purchaseDate),
            "environment": _enum(t.environment), "source": source, "updatedAt": _iso_now(),
            "firstSeenAt": prev.get("firstSeenAt") or _iso_now(),
            "GSI1PK": f"OTX#{t.originalTransactionId}", "GSI1SK": f"USER#{sub}"}
    if revoked: item["revokedAt"] = _ms_iso(t.revocationDate)
    if getattr(t, "appAccountToken", None): item["appAccountToken"] = str(t.appAccountToken)
    TABLE.put_item(Item=item)
    return item

def _user_by_otx(otx):
    r = TABLE.query(IndexName="GSI1", KeyConditionExpression=Key("GSI1PK").eq(f"OTX#{otx}"))
    for it in r.get("Items", []):
        if str(it.get("PK", "")).startswith("USER#"): return it["PK"][5:]
    return None

def _end_enrollments_for_product(sub, product_id, reason):
    """End the athlete's active enrollments on plans sold under product_id; drop their future unlogged sessions."""
    today = _today().isoformat(); n = 0
    r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") & Key("SK").begins_with("ENROLLMENT#"))
    for e in r.get("Items", []):
        if e.get("status") not in (None, "active"): continue
        meta = TABLE.get_item(Key={"PK": f"PLAN#{e.get('planId')}", "SK": "META"}).get("Item") or {}
        if meta.get("productId") != product_id and e.get("productId") != product_id: continue
        eid = e["SK"].split("#", 1)[1]
        TABLE.update_item(Key={"PK": e["PK"], "SK": e["SK"]}, UpdateExpression="SET #s = :s, endedAt = :t, endedReason = :r",
                          ExpressionAttributeNames={"#s": "status"}, ExpressionAttributeValues={":s": "ended", ":t": _iso_now(), ":r": reason})
        try:
            TABLE.update_item(Key={"PK": e["PK"], "SK": f"SUB#{e.get('planId')}"}, UpdateExpression="SET #s = :s, autoRenew = :f, endedReason = :r",
                              ExpressionAttributeNames={"#s": "status"}, ExpressionAttributeValues={":s": "ended", ":f": False, ":r": reason})
        except Exception as ex: print(f"sub row update skipped: {ex}")
        sr = {"Items": _sched_all(sub)}   # v65.4: all pages
        for s in sr.get("Items", []):
            if s.get("enrollmentId") != eid: continue
            if s["SK"].split("#")[1] <= today: continue
            if s.get("logStatus") in ("complete", "missed") or s.get("logPieceResults") or s.get("photoKeys") or int(s.get("commentCount") or 0): continue
            TABLE.delete_item(Key={"PK": s["PK"], "SK": s["SK"]})
        n += 1
    return n

def _billing_gate(sub, plan_id, event=None):
    """None when the athlete may enroll; otherwise a 402 response."""
    if _effective_mode(event)[0] != "paid" or not plan_id: return None
    meta = TABLE.get_item(Key={"PK": f"PLAN#{plan_id}", "SK": "META"}).get("Item") or {}
    pid = meta.get("productId")
    if not pid or meta.get("accessModel") == "free": return None
    prof = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"}).get("Item") or {}
    if prof.get("billingExempt"): return None
    if _active_entitlement(sub, pid): return None
    return _resp(402, {"error": "subscription required", "planId": plan_id, "productId": pid, "priceMonthly": meta.get("priceMonthly")})

# ---------- v65.5 mobile number + SMS consent ----------
# The app shows an optional "Mobile number" field with a separate, unticked consent box.
# A number is stored only together with consent. Clearing the number or unticking the box removes it.
# Every grant and revoke is also written as its own SMSCONSENT# row: carriers can ask for the consent record.
_US_E164 = re.compile(r"^\+1[2-9]\d{2}[2-9]\d{6}$")

def _sms_consent_parse(b):
    """(number, consent, error). Consent true needs a valid US number; anything else means 'no number'."""
    consent = b.get("smsConsent") is True
    num = b.get("mobileNumber")
    num = str(num).strip() if num not in (None, "") else None
    if consent:
        if not num or not _US_E164.match(num):
            return None, False, "mobileNumber must be a US mobile number like +12125550123"
        return num, True, None
    return None, False, None

def _sms_consent_save(sub, event, b, num, consent):
    """Apply a parsed consent change to the PROFILE row. Returns what GET /me/profile would now say."""
    now = _iso_now()
    http = ((event or {}).get("requestContext") or {}).get("http") or {}
    ip = str(http.get("sourceIp") or "unknown")[:64]
    ua = str(http.get("userAgent") or "unknown")[:200]
    src_ = str(b.get("smsConsentSource") or "unknown")[:20]
    ver = str(b.get("smsConsentVersion") or "unknown")[:20]
    key = {"PK": f"USER#{sub}", "SK": "PROFILE"}
    prof = TABLE.get_item(Key=key).get("Item") or {}
    had = bool(prof.get("smsConsent")); old = prof.get("mobileNumber")
    def _audit(action, number):
        TABLE.put_item(Item={"PK": f"USER#{sub}", "SK": f"SMSCONSENT#{now}#{uuid.uuid4().hex[:8]}", "itemType": "SMSCONSENT",
                             "action": action, "mobileNumber": number or "none", "at": now, "ip": ip, "userAgent": ua,
                             "source": src_, "version": ver})
    if consent:
        same = had and old == num and str(prof.get("smsConsentVersion") or "") == ver
        if same:
            return {"mobileNumber": num, "smsConsent": True, "mobileVerified": bool(prof.get("mobileVerified"))}
        keep_verified = bool(prof.get("mobileVerified")) and old == num   # same number, new wording: still verified
        TABLE.update_item(Key=key,
            UpdateExpression="SET mobileNumber = :n, smsConsent = :t, smsConsentAt = :a, smsConsentIp = :i, "
                             "smsConsentSource = :s, smsConsentVersion = :v, mobileVerified = :mv REMOVE smsConsentRevokedAt",
            ExpressionAttributeValues={":n": num, ":t": True, ":a": now, ":i": ip, ":s": src_, ":v": ver, ":mv": keep_verified})
        _audit("granted", num)
        print(f"[v65.5] sms consent granted sub {sub} source {src_} version {ver}")
        return {"mobileNumber": num, "smsConsent": True, "mobileVerified": keep_verified}
    if had or old:
        TABLE.update_item(Key=key,
            UpdateExpression="SET smsConsent = :f, mobileVerified = :f, smsConsentRevokedAt = :a REMOVE mobileNumber",
            ExpressionAttributeValues={":f": False, ":a": now})
        _audit("revoked", old)
        print(f"[v65.5] sms consent revoked sub {sub} source {src_}")
    return {"mobileNumber": None, "smsConsent": False, "mobileVerified": False}

def lambda_handler(event, context):
    if isinstance(event, dict) and event.get("task") == "deliverWeeks":
        return _resp(200, sweep_deliveries())
    if isinstance(event, dict) and event.get("task") == "sendNotifications":
        return _resp(200, notification_sweep())
    rk = event.get("routeKey", "")
    try:
        if rk == "POST /apple/notifications":   # v65 PUBLIC: App Store Server Notifications V2; Apple's signature is the auth
            b = _body(event); sp = b.get("signedPayload")
            if not sp: return _resp(400, {"error": "signedPayload required"})
            if not _ASL_OK: return _resp(503, {"error": "verifier unavailable"})
            payload, env = _asl_verify(sp, "notification")
            if payload is None:
                print("WARN: apple notification rejected (signature)"); return _resp(401, {"error": "bad signature"})
            ntype = str(_enum(payload.notificationType) or ""); stype = str(_enum(getattr(payload, "subtype", None)) or "")
            data = getattr(payload, "data", None)
            log = {"PK": "ASN", "SK": f"{_iso_now()}#{uuid.uuid4().hex[:8]}", "itemType": "asn", "type": ntype, "subtype": stype,
                   "environment": env, "notificationUUID": str(getattr(payload, "notificationUUID", "") or "")}
            if data is not None and getattr(data, "signedTransactionInfo", None):
                txn = _verifier(env).verify_and_decode_signed_transaction(data.signedTransactionInfo)
                otx = str(txn.originalTransactionId)
                user = str(getattr(txn, "appAccountToken", "") or "").lower() or None
                if user and not TABLE.get_item(Key={"PK": f"USER#{user}", "SK": "PROFILE"}).get("Item"): user = None
                user = user or _user_by_otx(otx)
                log.update({"productId": txn.productId, "originalTransactionId": otx, "user": user})
                if user:
                    ent = _ent_from_txn(user, txn, source=f"asn:{ntype}")
                    log["status"] = ent.get("status")
                    if ent.get("status") in ("expired", "revoked"):
                        log["enrollmentsEnded"] = _end_enrollments_for_product(user, txn.productId, "subscription-lapsed")
                else:
                    print(f"apple notification {ntype}: no user for otx {otx} (product {txn.productId})")
            TABLE.put_item(Item=log)
            return _resp(200, {"ok": True})
        if rk == "POST /install":   # v66 PUBLIC: install beacon, first launch before any sign-in
            if len(event.get("body") or "") > 1024: return _resp(413, {"error": "too large"})
            try: _ib = _body(event)
            except Exception: return _resp(400, {"error": "bad json"})
            if not isinstance(_ib, dict): return _resp(400, {"error": "object required"})
            _code, _out = _install_put(_ib)
            return _resp(_code, _out)
        if rk == "POST /devices":
            b = _body(event)
            _arn = PLATFORM_ARN_PROD if b.get("apnsEnv") == "production" else PLATFORM_ARN
            ep = SNS.create_platform_endpoint(
                PlatformApplicationArn=_arn,
                Token=b["token"])["EndpointArn"]
            TABLE.update_item(Key={"PK": f"USER#{_claims(event)['sub']}", "SK": "PROFILE"},
                UpdateExpression="SET endpointArn = :e, deviceToken = :t, tz = :z",
                ExpressionAttributeValues={":e": ep, ":t": b["token"],
                    ":z": b.get("timezone", "America/New_York")})
            return _resp(200, {"ok": True})
        if rk == "POST /me/notification-settings":
            b = _body(event)
            upd, vals = [], {}
            for f, k in [("morningTime", ":m"), ("eveningTime", ":ev"), ("notificationsEnabled", ":en")]:
                if f in b:
                    upd.append(f"{f} = {k}"); vals[k] = b[f]
            if upd:
                TABLE.update_item(Key={"PK": f"USER#{_claims(event)['sub']}", "SK": "PROFILE"},
                    UpdateExpression="SET " + ", ".join(upd),
                    ExpressionAttributeValues=vals)
            return _resp(200, {"ok": True})
        if rk == "POST /signup":
            # PUBLIC self-signup (beta: open registration; add verification pre-launch)
            b = _body(event)
            username = b["username"].strip().lower()
            password = b["password"]
            name = b.get("name", username)
            if len(username) < 3: return _resp(400, {"error": "username too short"})
            # v43-signup-email: collect email so password reset is possible
            _su_email = (b.get("email") or "").strip()
            _su_attrs = [{"Name": "preferred_username", "Value": name}]
            if _su_email:
                _su_attrs += [{"Name": "email", "Value": _su_email},
                              {"Name": "email_verified", "Value": "true"}]
            try:
                u = IDP.admin_create_user(UserPoolId=POOL_ID, Username=username,
                    MessageAction="SUPPRESS",
                    UserAttributes=_su_attrs)  # v43-signup-email
                asub = next(a["Value"] for a in u["User"]["Attributes"] if a["Name"] == "sub")
            except IDP.exceptions.UsernameExistsException:
                return _resp(409, {"error": "username taken"})
            try:  # v45-signup-guard
                IDP.admin_set_user_password(UserPoolId=POOL_ID, Username=username,
                                            Password=password, Permanent=True)
            except IDP.exceptions.InvalidPasswordException:
                IDP.admin_delete_user(UserPoolId=POOL_ID, Username=username)
                return _resp(400, {"error": "Password needs at least 8 characters "
                    "including an uppercase letter, a lowercase letter, and a number."})
            except Exception as e:
                print(f"v45 signup set-pw failed: {e}")
                try: IDP.admin_delete_user(UserPoolId=POOL_ID, Username=username)
                except Exception as e2: print(f"v45 orphan cleanup failed: {e2}")
                return _resp(500, {"error": "Could not finish creating the account. Please try again."})
            TABLE.put_item(Item={"PK": f"USER#{asub}", "SK": "PROFILE", "itemType": "PROFILE",
                "name": name, "username": username, "selfSignup": True,
                **({"email": _su_email} if _su_email else {}),
                "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()})
            return _resp(200, {"username": username, "ok": True})

        if rk == "POST /invites/redeem":
            b = _body(event)
            code = b["code"].strip().upper()
            inv = TABLE.get_item(Key={"PK": f"INVITE#{code}", "SK": "META"}).get("Item")
            if not inv or inv.get("used"): return _resp(404, {"error": "invalid or used code"})
            IDP.admin_set_user_password(UserPoolId=POOL_ID, Username=inv["username"],
                                        Password=b["newPassword"], Permanent=True)
            first = (b.get("firstName") or "").strip()
            last = (b.get("lastName") or "").strip()
            nick = (b.get("nickname") or "").strip()
            email = (b.get("email") or "").strip()
            display = (f"{first} {last}").strip() or nick or inv["username"]
            attrs = []
            if email:
                attrs += [{"Name": "email", "Value": email},
                          {"Name": "email_verified", "Value": "true"}]
            if nick or first:
                attrs.append({"Name": "preferred_username", "Value": nick or display})
            if attrs:
                try:
                    IDP.admin_update_user_attributes(UserPoolId=POOL_ID,
                        Username=inv["username"], UserAttributes=attrs)
                except Exception as e:
                    print(f"attr update skipped: {e}")
            asub = inv.get("athleteSub")
            if asub and (first or last or nick or email):
                sets = ["#n = :n"]; vals = {":n": display}
                for k, v in (("firstName", first), ("lastName", last),
                             ("nickname", nick), ("email", email)):
                    if v:
                        sets.append(f"{k} = :{k}"); vals[f":{k}"] = v
                TABLE.update_item(Key={"PK": f"USER#{asub}", "SK": "PROFILE"},
                    UpdateExpression="SET " + ", ".join(sets),
                    ExpressionAttributeNames={"#n": "name"},
                    ExpressionAttributeValues=vals)
            TABLE.update_item(Key={"PK": f"INVITE#{code}", "SK": "META"},
                UpdateExpression="SET used = :t, redeemedAt = :r",
                ExpressionAttributeValues={":t": True,
                    ":r": datetime.datetime.now(datetime.timezone.utc).isoformat()})
            return _resp(200, {"username": inv["username"], "ok": True})

        claims = _claims(event); sub = claims["sub"]
        _stamp_last_seen(event, sub)  # v58-last-seen

        if rk == "POST /subscriptions":
            b = _body(event)
            _gate = _billing_gate(sub, b.get("planId"), event)   # v65.1: build-aware
            if _gate: return _gate
            start_str = b.get("startDate")
            if b.get("raceDate") and not start_str:
                start_str, rerr = _race_start(b["planId"], b["raceDate"], b.get("chosenWeekdays"))
                if rerr: return _resp(400, {"error": rerr})
            out, err = create_subscription(sub, b["planId"], start_str, b.get("chosenWeekdays"),
                                           race_date=b.get("raceDate"), race_name=b.get("raceName"), txn_id=b.get("transactionId"), product_id=b.get("productId"))
            if not err and b.get("raceDate"): out["computedStart"] = start_str
            return _resp(400, {"error": err}) if err else _resp(200, out)
        if rk == "POST /me/plan-request":   # v65.3
            b = _body(event)
            rt = str(b.get("raceType") or "").strip().lower()
            if rt not in ("run", "triathlon", "multisport", "strength", "other"): return _resp(400, {"error": "raceType must be run, triathlon, multisport, strength or other"})
            notes = str(b.get("notes") or "").strip()
            if not notes: return _resp(400, {"error": "add a note"})
            rd = b.get("raceDate") or None
            if rd:
                try: datetime.date.fromisoformat(str(rd)[:10]); rd = str(rd)[:10]
                except ValueError: return _resp(400, {"error": "raceDate must be YYYY-MM-DD"})
            today_iso = _today().isoformat()
            dup = TABLE.query(KeyConditionExpression="PK = :p AND begins_with(SK, :s)",
                              ExpressionAttributeValues={":p": f"USER#{sub}", ":s": f"REQ#{today_iso}"}, Limit=1)
            if dup.get("Items"): return _resp(429, {"error": "one request per day"})
            prof = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"}).get("Item") or {}
            rid = uuid.uuid4().hex[:8]; now = _iso_now()
            item = {"PK": f"USER#{sub}", "SK": f"REQ#{today_iso}#{rid}", "itemType": "PLANREQ", "GSI1PK": "PLANREQ", "GSI1SK": now,
                    "requestId": rid, "raceType": rt, "raceDate": rd, "notes": notes[:2000], "status": "new",
                    "athleteName": prof.get("name", ""), "username": prof.get("username", ""), "email": prof.get("email", ""),
                    "createdAt": now}
            TABLE.put_item(Item=item)
            _notify_plan_request(item)
            print(f"plan request {rid} from {sub} ({rt})")
            return _resp(200, {"ok": True, "id": rid})
        if rk == "GET /coach/plan-requests":   # v65.3
            if not _is_coach(event): return _resp(403, {"error": "coaches only"})
            q = TABLE.query(IndexName="GSI1", KeyConditionExpression="GSI1PK = :p", ExpressionAttributeValues={":p": "PLANREQ"},
                            ScanIndexForward=False, Limit=100)
            out = [{k: v for k, v in it.items() if k not in ("PK", "GSI1PK", "GSI1SK")} | {"athleteSub": it["PK"].split("#", 1)[1]} for it in q.get("Items", [])]
            return _resp(200, {"requests": out})
        if rk == "GET /me/billing":   # v65
            prof = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"}).get("Item") or {}
            _em, _bc = _effective_mode(event)   # v65.1
            return _resp(200, {"mode": _em, "storeMode": _bc["mode"], "minPaidBuild": _bc["minPaidBuild"], "appBuild": _app_build(event),
                               "exempt": bool(prof.get("billingExempt")),
                               "entitlements": [_ent_clean(e) for e in _entitlements(sub)], "serverTime": _iso_now(),
                               "verifier": "ok" if _ASL_OK else "unavailable"})
        if rk == "POST /me/iap":   # v65: StoreKit 2 signed transaction (purchase or restore) -> entitlement
            b = _body(event); jws = b.get("signedTransaction")
            if not jws: return _resp(400, {"error": "signedTransaction required"})
            if not _ASL_OK: return _resp(503, {"error": "verifier unavailable"})
            txn, env = _asl_verify(jws, "transaction")
            if txn is None: return _resp(401, {"error": "transaction failed verification"})
            tok = str(getattr(txn, "appAccountToken", "") or "").lower()
            if tok and tok != str(sub).lower():
                print(f"ERROR: iap appAccountToken {tok} != caller {sub}"); return _resp(409, {"error": "purchase belongs to a different GET FIT account"})
            ent = _ent_from_txn(sub, txn, source=f"app:{env.lower()}")
            return _resp(200, {"entitlement": _ent_clean(ent), "mode": _billing_mode()})
        if rk == "GET /me/subscriptions":
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") &
                            Key("SK").begins_with("SUB#"))
            return _resp(200, {"subscriptions": r.get("Items", [])})
        if rk == "POST /subscriptions/cancel":
            b = _body(event)
            try:
                TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": f"SUB#{b['planId']}"},
                    UpdateExpression="SET autoRenew = :f",
                    ConditionExpression="attribute_exists(PK)",
                    ExpressionAttributeValues={":f": False})
            except TABLE.meta.client.exceptions.ConditionalCheckFailedException:
                return _resp(404, {"error": "no subscription for that plan"})
            return _resp(200, {"ok": True,
                "note": "access continues until currentPeriodEnd; delivered weeks are yours to keep"})
        if rk == "POST /subscriptions/unsubscribe":
            b = _body(event)
            pid = b["planId"]
            subitem = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": f"SUB#{pid}"}).get("Item")
            if not subitem:
                return _resp(404, {"error": "no subscription for that plan"})
            eid = subitem.get("enrollmentId")
            r = {"Items": _sched_all(sub)}   # v65.4: all pages
            removed = 0
            with TABLE.batch_writer() as bw:
                for it in r.get("Items", []):
                    if it.get("enrollmentId") == eid and it.get("logStatus", "pending") == "pending":
                        bw.delete_item(Key={"PK": it["PK"], "SK": it["SK"]})
                        removed += 1
            TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": f"SUB#{pid}"},
                UpdateExpression="SET #s = :e, autoRenew = :f",
                ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={":e": "ended", ":f": False})
            if eid:
                try:
                    TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": f"ENROLLMENT#{eid}"},
                        UpdateExpression="SET #s = :e",
                        ConditionExpression="attribute_exists(PK)",
                        ExpressionAttributeNames={"#s": "status"},
                        ExpressionAttributeValues={":e": "ended"})
                except TABLE.meta.client.exceptions.ConditionalCheckFailedException:
                    pass
            return _resp(200, {"ok": True, "sessionsRemoved": removed,
                "note": "logged sessions kept; future sessions removed from your calendar"})

        if rk == "POST /me/link-coach":
            b = _body(event)
            code = b["code"].strip().upper()
            inv = TABLE.get_item(Key={"PK": f"INVITE#{code}", "SK": "META"}).get("Item")
            if not inv or inv.get("used"): return _resp(404, {"error": "invalid or used code"})
            coach = inv.get("coachSub")
            if not coach: return _resp(400, {"error": "code has no coach attached"})
            TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"},
                UpdateExpression="SET itemType = :it, GSI1PK = :g1, GSI1SK = :g2",
                ExpressionAttributeValues={":it": "PROFILE",
                    ":g1": f"COACH#{coach}", ":g2": f"ATHLETE#{sub}#PROFILE"})
            TABLE.update_item(Key={"PK": f"INVITE#{code}", "SK": "META"},
                UpdateExpression="SET used = :t, redeemedAt = :r, linkedSub = :s",
                ExpressionAttributeValues={":t": True, ":s": sub,
                    ":r": datetime.datetime.now(datetime.timezone.utc).isoformat()})
            return _resp(200, {"ok": True, "linked": True})
        if rk == "POST /enrollments":
            b = _body(event)
            _gate = _billing_gate(sub, b.get("planId"), event)   # v65.1: build-aware
            if _gate: return _gate
            start_str = b.get("startDate")
            if b.get("raceDate") and not start_str:
                start_str, rerr = _race_start(b["planId"], b["raceDate"], b.get("chosenWeekdays"))
                if rerr: return _resp(400, {"error": rerr})
            out, err = materialize(sub, b["planId"], start_str, b.get("chosenWeekdays"), False, txn_id=b.get("transactionId"), product_id=b.get("productId"))
            if err: return _resp(404, {"error": err})
            if b.get("raceDate"):
                out["computedStart"] = start_str
                upd = "SET raceDate = :r"; vals = {":r": b["raceDate"]}
                if b.get("raceName"):
                    upd += ", raceName = :n"; vals[":n"] = b["raceName"]
                TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": f"ENROLLMENT#{out['enrollmentId']}"},
                    UpdateExpression=upd, ExpressionAttributeValues=vals)
            return _resp(200, out)
        if rk == "POST /me/sessions/delete":
            b = _body(event)
            dsk = b.get("sessionSK") or ""
            if not dsk.startswith("SCHED#"):
                return _resp(400, {"error": "sessionSK required"})
            it = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": dsk}).get("Item")
            if not it:
                return _resp(404, {"error": "not found"})
            if it.get("planId") != "my-workouts" or it.get("coachManaged"):
                return _resp(403, {"error": "only self-logged workouts can be deleted"})
            TABLE.delete_item(Key={"PK": f"USER#{sub}", "SK": dsk},
                ConditionExpression="attribute_exists(PK)")
            return _resp(200, {"ok": True, "deleted": dsk})
        if rk == "POST /me/sessions":
            b = _body(event)
            date = b.get("date"); raw = (b.get("rawText") or "").strip()
            if not date or not raw: return _resp(400, {"error": "date and rawText required"})
            st, bench = stype_bench(raw)
            if b.get("sessionType") in ("run", "swim", "bike", "row", "brick", "strength", "rest", "conditioning"):
                st = b["sessionType"]
            title = (b.get("title") or "").strip()[:60] or athlete_title(None, "", st, raw)
            eid = None
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") &
                            Key("SK").begins_with("ENROLLMENT#"))
            for e in r.get("Items", []):
                if e.get("planId") == "my-workouts" and e.get("status") == "active":
                    eid = e["enrollmentId"]; break
            if not eid:
                eid = str(uuid.uuid4())
                TABLE.put_item(Item={"PK": f"USER#{sub}", "SK": f"ENROLLMENT#{eid}",
                    "itemType": "ENROLLMENT", "enrollmentId": eid, "planId": "my-workouts",
                    "planTitle": "My Workouts", "startDate": date, "status": "active",
                    "coachManaged": False,
                    "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()})
            sk = f"SCHED#{date}#{uuid.uuid4()}"
            item = {"PK": f"USER#{sub}", "SK": sk,
                "itemType": "SCHED", "enrollmentId": eid, "planId": "my-workouts",
                "planTitle": "My Workouts", "scheduledDate": date, "title": title,
                "coachTitle": f"Athlete add · {date}", "sessionType": st, "rawText": raw,
                "prescriptions": [parse_cell(raw)], "coachManaged": False,
                "logStatus": "pending"}
            _cp = b.get("prescriptions")
            if isinstance(_cp, list) and _cp:
                for _i, _p in enumerate(_cp):
                    if isinstance(_p, dict) and "order" not in _p:
                        _p["order"] = _i
                item["prescriptions"] = _cp
            _pr = b.get("pieceResults")
            if isinstance(_pr, list) and _pr:
                item["logPieceResults"] = _pr
            if isinstance(b.get("warmupDone"), bool):
                item["logWarmupDone"] = b["warmupDone"]
            if isinstance(b.get("postworkDone"), bool):
                item["logPostworkDone"] = b["postworkDone"]
            ls = b.get("logStatus")
            if ls in ("complete", "missed"):
                item["logStatus"] = ls
                item["loggedAt"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
                if b.get("logResultText"): item["logResultText"] = str(b["logResultText"])[:2000]
                if b.get("logComment"): item["logComment"] = str(b["logComment"])[:2000]
                if b.get("timeSource"): item["logTimeSource"] = str(b["timeSource"])[:20]   # v65.7
                if b.get("logTimeSeconds"):
                    try: item["logTimeSeconds"] = int(b["logTimeSeconds"])
                    except Exception: pass
                if b.get("logRPE"):
                    try: item["logRPE"] = int(b["logRPE"])
                    except Exception: pass
            TABLE.put_item(Item=item)
            if item.get("logComment"):   # v59.3: self-logged note starts the comment thread too
                try: _comment_add(sub, sk, "athlete", sub, item["logComment"], session=item)
                except Exception as e: print(f"[v59.3] self-log->comment failed: {e}")
            return _resp(200, {"ok": True, "enrollmentId": eid, "title": title,
                               "sessionType": st, "sk": sk, "date": date,
                               "logged": ls in ("complete", "missed")})
        if rk == "POST /me/profile":
            b = _body(event)
            allowed = {k: str(b[k])[:80] for k in ("nickname", "firstName", "lastName", "email") if k in b}  # v44-profile-email
            if "birthDate" in b:   # v64.0: "" clears; otherwise must parse
                _bd = str(b.get("birthDate") or "").strip()
                if _bd and not _parse_birth(_bd): return _resp(400, {"error": "birthDate must be YYYY-MM-DD"})
                allowed["birthDate"] = _bd[:10]
            _sms = ("smsConsent" in b) or ("mobileNumber" in b)   # v65.5
            _inst = "installId" in b   # v66
            if not allowed and not _sms and not _inst: return _resp(400, {"error": "nothing to update"})
            if _sms:   # validate before anything is written, so a bad number never half-saves
                _sms_num, _sms_ok, _sms_err = _sms_consent_parse(b)
                if _sms_err: return _resp(400, {"error": _sms_err})
            if allowed:
                upd = ", ".join(f"#{k} = :{k}" for k in allowed)
                TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"},
                    UpdateExpression=f"SET {upd}",
                    ExpressionAttributeNames={f"#{k}": k for k in allowed},
                    ExpressionAttributeValues={f":{k}": v for k, v in allowed.items()})
            _pe = (allowed.get("email") or "").strip()
            if _pe:
                try:
                    IDP.admin_update_user_attributes(UserPoolId=POOL_ID,
                        Username=claims.get("cognito:username") or claims.get("username") or sub,
                        UserAttributes=[{"Name": "email", "Value": _pe},
                                        {"Name": "email_verified", "Value": "true"}])
                except Exception as e:
                    print(f"v44 email attr update failed: {e}")
            _pout = {"ok": True, "updated": list(allowed)}
            if _inst and _install_link(sub, b.get("installId")): _pout["updated"].append("installId")   # v66
            if _sms:   # v65.5
                _pout.update(_sms_consent_save(sub, event, b, _sms_num, _sms_ok))
                _pout["updated"] += ["mobileNumber", "smsConsent"]
            return _resp(200, _pout)
        if rk == "GET /me/enrollments/schedule":   # v64.4
            q = event.get("queryStringParameters") or {}
            info, err = _schedule_info(sub, q.get("enrollmentId") or "")
            return _resp(404 if err else 200, info if info else {"error": err})
        if rk == "POST /me/enrollments/reschedule":   # v64.4 — athlete edits training days
            b = _body(event)
            out, err = _reschedule_enrollment(sub, str(b.get("enrollmentId") or ""), b.get("chosenWeekdays"))
            return _resp(400 if err else 200, out if out else {"error": err})
        if rk == "POST /me/enrollments/leave":  # v47-leave-plan
            b = _body(event)
            eid = b.get("enrollmentId")
            if not eid: return _resp(400, {"error": "enrollmentId required"})
            er2 = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": f"ENROLLMENT#{eid}"}).get("Item")
            if not er2: return _resp(404, {"error": "enrollment not found"})
            if er2.get("coachManaged"): return _resp(403, {"error": "coach-managed plans can't be left here"})
            today_iso = _today().isoformat()
            r2 = {"Items": _sched_all(sub)}   # v65.4: all pages
            doomed = [s for s in r2.get("Items", [])
                      if s.get("enrollmentId") == eid
                      and (s.get("scheduledDate") or "") >= today_iso
                      and s.get("logStatus") not in ("complete", "missed")
                      and not s.get("logPieceResults") and not s.get("photoKeys")]
            if len(doomed) > 400: return _resp(400, {"error": "safety cap exceeded"})
            for s in doomed:
                TABLE.delete_item(Key={"PK": s["PK"], "SK": s["SK"]},
                    ConditionExpression="attribute_not_exists(logPieceResults) AND "
                        "(attribute_not_exists(logStatus) OR logStatus = :p)",
                    ExpressionAttributeValues={":p": "pending"})
            TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": f"ENROLLMENT#{eid}"},
                UpdateExpression="SET #st = :s, leftAt = :t",
                ExpressionAttributeNames={"#st": "status"},
                ExpressionAttributeValues={":s": "left",
                    ":t": datetime.datetime.now(datetime.timezone.utc).isoformat()})
            return _resp(200, {"ok": True, "removed": len(doomed)})
        if rk == "POST /me/account/delete":  # v48-account-delete
            b = _body(event)
            if b.get("confirm") != "DELETE":
                return _resp(400, {"error": "confirmation required"})
            # 1. every DynamoDB item under this user
            _dd = 0; _lek = None
            while True:
                _kw = {"KeyConditionExpression": Key("PK").eq(f"USER#{sub}")}
                if _lek: _kw["ExclusiveStartKey"] = _lek
                _r = TABLE.query(**_kw)
                for _it in _r.get("Items", []):
                    TABLE.delete_item(Key={"PK": _it["PK"], "SK": _it["SK"]}); _dd += 1
                _lek = _r.get("LastEvaluatedKey")
                if not _lek: break
            # 2. photos prefix in S3
            _s3 = boto3.client("s3"); _pd = 0
            try:
                _pg = _s3.get_paginator("list_objects_v2")
                for _pgr in _pg.paginate(Bucket="getfit-photos-446100759389", Prefix=f"photos/{sub}/"):
                    _ks = [{"Key": o["Key"]} for o in _pgr.get("Contents", [])]
                    if _ks:
                        _s3.delete_objects(Bucket="getfit-photos-446100759389", Delete={"Objects": _ks})
                        _pd += len(_ks)
            except Exception as e:
                print(f"v48 photo cleanup failed: {e}")
            # 3. the Cognito user
            _un = claims.get("cognito:username") or claims.get("username") or sub
            try:
                IDP.admin_delete_user(UserPoolId=POOL_ID, Username=_un)
            except Exception as e:
                print(f"v48 cognito delete failed: {e}")
                return _resp(500, {"error": "account data removed but sign-in deletion failed; contact support"})
            return _resp(200, {"ok": True, "itemsDeleted": _dd, "photosDeleted": _pd})
        if rk == "GET /me/enrollments":
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") &
                            Key("SK").begins_with("ENROLLMENT#"))
            return _resp(200, {"enrollments": r.get("Items", [])})
        if rk == "GET /me/schedule":
            q = event.get("queryStringParameters") or {}
            items, count = _sched_q(sub, q.get("from"), q.get("to"))
            for _s in items:   # v64.7: a bare "5k TT" cell sets a benchmark, whatever type it was saved with
                if not _s.get("establishesBenchmark"):
                    _eb = stype_bench(str(_s.get("rawText") or ""))[1]
                    if _eb in TT_DISTANCE_M: _s["establishesBenchmark"] = _eb
            _pw = {}   # v64.8: total weeks in the plan, so the app can say "Week 3 of 6"
            for _s in items:
                _pid = _s.get("planId")
                if _pid and _pid not in ("my-workouts", "coach-extras", "c2-wod"):
                    if _pid not in _pw:
                        try:
                            _pw[_pid] = int((TABLE.get_item(Key={"PK": f"PLAN#{_pid}", "SK": "META"}).get("Item") or {}).get("durationWeeks") or 0)
                        except Exception as e:
                            print(f"[v64.8] planWeeks lookup failed for {_pid} (non-fatal): {e}"); _pw[_pid] = 0
                    if _pw[_pid] > 0: _s["planWeeks"] = _pw[_pid]
                _t = str(_s.get("title") or "")   # v64.8: sessions delivered before this version say "Today's Run"
                if _s.get("establishesBenchmark") and _t.startswith("Today's Run"):
                    _s["title"] = "Today's Time Trial" + _t[len("Today's Run"):]
            er = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") &
                             Key("SK").begins_with("ENROLLMENT#"))
            managed = {e.get("enrollmentId") for e in er.get("Items", [])
                       if e.get("coachManaged") and not e.get("isSubscription")}
            if managed:
                today = _today()
                horizon = (today + datetime.timedelta(days=((6 - today.weekday()) % 7) or 7)).isoformat()   # v60.4: next week visible from Sunday
                items = [s for s in items
                         if s.get("enrollmentId") not in managed
                         or (s.get("scheduledDate") or "") <= horizon]
                count = len(items)
            # v46-week-mask: marketplace/subscription content locks beyond this week;
            # the plan's first week always unlocks. Dots+titles survive; content strips.
            _mk = {}
            for e in er.get("Items", []):
                pid = e.get("planId")
                if e.get("coachManaged") or pid in ("my-workouts", "coach-extras"): continue
                _mk[e.get("enrollmentId")] = str(e.get("startDate") or e.get("firstSession")
                    or e.get("firstSessionDate") or "")[:10]
            if _mk:
                _t2 = _today()
                _hz = (_t2 + datetime.timedelta(days=((6 - _t2.weekday()) % 7) or 7)).isoformat()   # v60.4
                for s in items:
                    _eid = s.get("enrollmentId")
                    if _eid not in _mk: continue
                    _sd = (s.get("scheduledDate") or "")[:10]
                    if not _sd or _sd <= _hz: continue
                    _f = _mk[_eid]
                    if _f:
                        try:
                            _fd = datetime.date.fromisoformat(_f)
                            _w1 = (_fd + datetime.timedelta(days=((6 - _fd.weekday()) % 7) or 7)).isoformat()   # v60.4
                            if _sd <= _w1: continue
                        except ValueError: pass
                    s.pop("rawText", None); s.pop("prescriptions", None)
                    s["locked"] = True
            return _resp(200, {"sessions": items, "count": count})
        if rk == "GET /me/chat/status":   # v65.8 — Profile card + Today pill; never marks read
            prof = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"}).get("Item") or {}
            if not _is_coached(prof): return _resp(403, {"error": "chat is for coached athletes", "coached": False})
            return _resp(200, _chat_payload(sub, _chat_head(sub)))
        if rk == "GET /me/chat":   # v65.8 — the thread; opening it marks coach messages read
            prof = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"}).get("Item") or {}
            if not _is_coached(prof): return _resp(403, {"error": "chat is for coached athletes", "coached": False})
            thread, raw = _comment_thread(sub, CHAT_SK)
            now = datetime.datetime.now(datetime.timezone.utc).isoformat()
            for i, c in enumerate(raw):
                if c.get("author") == "coach" and not c.get("readByAthleteAt"):
                    TABLE.update_item(Key={"PK": c["PK"], "SK": c["SK"]}, UpdateExpression="SET readByAthleteAt = :t",
                                      ExpressionAttributeValues={":t": now})
                    thread[i]["readByAthleteAt"] = now   # the reply reflects the stamp just written
            st = _chat_payload(sub, _chat_head(sub), mark_read=True)
            return _resp(200, {"sessionSK": CHAT_SK, "comments": thread, **st})
        if rk == "POST /me/chat":   # v65.8
            prof = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"}).get("Item") or {}
            if not _is_coached(prof): return _resp(403, {"error": "chat is for coached athletes", "coached": False})
            b = _body(event)
            row = _comment_add(sub, CHAT_SK, "athlete", sub, b.get("text"))
            if not row: return _resp(400, {"error": "empty message"})
            return _resp(200, {"ok": True, "comment": {k: row.get(k) for k in ("SK", "author", "authorName", "text", "createdAt")}})
        if rk == "GET /me/comments":   # v59
            q = event.get("queryStringParameters") or {}
            ssk = q.get("sessionSK") or ""
            if not _thread_sk_ok(ssk): return _resp(400, {"error": "sessionSK required"})   # v65.8
            thread, raw = _comment_thread(sub, ssk)
            now = datetime.datetime.now(datetime.timezone.utc).isoformat()
            for c in raw:   # mark coach messages read by the athlete
                if c.get("author") == "coach" and not c.get("readByAthleteAt"):
                    TABLE.update_item(Key={"PK": c["PK"], "SK": c["SK"]}, UpdateExpression="SET readByAthleteAt = :t",
                                      ExpressionAttributeValues={":t": now})
            TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": ssk}, UpdateExpression="SET athleteUnread = :z",
                              ConditionExpression="attribute_exists(SK)", ExpressionAttributeValues={":z": 0})
            return _resp(200, {"sessionSK": ssk, "comments": thread})
        if rk == "POST /me/comments":   # v59
            b = _body(event)
            ssk = b.get("sessionSK") or ""
            if not _thread_sk_ok(ssk): return _resp(400, {"error": "sessionSK required"})   # v65.8
            row = _comment_add(sub, ssk, "athlete", sub, b.get("text"))
            if not row: return _resp(404, {"error": "session not found or empty text"})
            return _resp(200, {"ok": True, "comment": {k: row.get(k) for k in ("SK", "author", "authorName", "text", "createdAt")}})
        if rk == "POST /logs":
            b = _body(event)
            prev = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": b["sessionSK"]}, ProjectionExpression="logComment").get("Item") or {}  # v59
            upd, vals = ["logStatus = :s", "loggedAt = :t"], {
                ":s": b.get("status", "complete"),
                ":t": datetime.datetime.now(datetime.timezone.utc).isoformat()}
            for f, k in [("comment", ":c"), ("resultText", ":r"), ("timeSeconds", ":ts"), ("photoKeys", ":p")]:
                if f in b:
                    upd.append(f"log{f[0].upper()}{f[1:]} = {k}"); vals[k] = b[f]
            TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": b["sessionSK"]},
                              UpdateExpression="SET " + ", ".join(upd),
                              ExpressionAttributeValues=vals)
            c = (b.get("comment") or "").strip()   # v59: the log note is message #0 of the thread
            if c and c != (prev.get("logComment") or "").strip():
                try: _comment_add(sub, b["sessionSK"], "athlete", sub, c)
                except Exception as e: print(f"[v59] log->comment failed: {e}")
            _bm = _tt_benchmark(sub, b["sessionSK"], b)   # v64.5
            return _resp(200, {"ok": True, **({"benchmark": _bm} if _bm else {})})
        if rk == "POST /sessions/move":
            b = _body(event)
            nsk = _move(sub, b["sessionSK"], b["newDate"])
            return _resp(404, {"error": "not found"}) if not nsk else _resp(200, {"ok": True, "newSessionSK": nsk})
        if rk == "GET /me/races":   # v64.2 — what the app counts down to
            today = _today().isoformat()
            out = {}
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") & Key("SK").begins_with("RACE#"))
            for it in r.get("Items", []):
                d = str(it.get("raceDate") or it["SK"][5:])[:10]
                if d >= today: out[d] = {"raceDate": d, "raceName": (it.get("raceName") or "Race").strip(), "source": "coach"}
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") & Key("SK").begins_with("ENROLLMENT#"))
            for e in r.get("Items", []):
                d = str(e.get("raceDate") or "")[:10]
                if d and d >= today and e.get("status") == "active" and d not in out:
                    out[d] = {"raceDate": d, "raceName": (e.get("raceName") or e.get("planTitle") or "Race").strip(),
                              "source": "plan", "planTitle": e.get("planTitle", "")}
            t0 = _today()
            races = sorted(out.values(), key=lambda x: x["raceDate"])
            for x in races:
                x["daysUntil"] = (datetime.date.fromisoformat(x["raceDate"]) - t0).days
            return _resp(200, {"races": races, "next": races[0] if races else None})
        if rk == "GET /me/profile":   # v60.3
            prof = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"}).get("Item") or {}
            out = {k: prof.get(k, "") for k in ("firstName", "lastName", "nickname", "email", "username", "name")}
            out["coached"] = bool((prof.get("GSI1PK") or "").startswith("COACH#"))
            out["photoUrl"] = _photo_url(prof.get("photoKey"))
            out["tags"] = [str(t) for t in (prof.get("tags") or [])]
            out["birthDate"] = prof.get("birthDate", "")   # v64.0
            out["age"] = _age_from_birth(prof.get("birthDate"))
            out["nextBirthdayDays"] = _days_to_birthday(prof.get("birthDate"))
            out["mobileNumber"] = prof.get("mobileNumber") or None   # v65.5
            out["smsConsent"] = bool(prof.get("smsConsent"))
            out["mobileVerified"] = bool(prof.get("mobileVerified"))
            return _resp(200, out)
        if rk == "POST /photos/presign":
            b = _body(event)
            if b.get("kind") == "profile":   # v60.3: one fixed key per athlete; overwrite on re-upload
                key = f"profile/{sub}.jpg"
                up = S3.generate_presigned_url("put_object", Params={"Bucket": BUCKET, "Key": key,
                    "ContentType": b.get("contentType", "image/jpeg")}, ExpiresIn=900)
                TABLE.update_item(Key={"PK": f"USER#{sub}", "SK": "PROFILE"}, UpdateExpression="SET photoKey = :k",
                                  ExpressionAttributeValues={":k": key})
                return _resp(200, {"uploadUrl": up, "key": key})
            key = f"photos/{sub}/{uuid.uuid4()}.jpg"
            up = S3.generate_presigned_url("put_object", Params={"Bucket": BUCKET, "Key": key,
                "ContentType": b.get("contentType", "image/jpeg")}, ExpiresIn=900)
            return _resp(200, {"uploadUrl": up, "key": key})
        if rk == "POST /photos/delete":
            b = _body(event)
            k = b.get("key") or ""
            if not k.startswith(f"photos/{sub}/"):
                return _resp(403, {"error": "you can only delete your own photos"})
            S3.delete_object(Bucket=BUCKET, Key=k)
            return _resp(200, {"ok": True, "deleted": k})
        if rk == "POST /photos/view":
            b = _body(event)
            if not (b.get("key", "").startswith(f"photos/{sub}/") or b.get("key") == f"profile/{sub}.jpg") and not _is_coach(event):  # v49-photo-owner, v60.3 profile
                return _resp(403, {"error": "you can only view your own photos"})
            return _resp(200, {"viewUrl": S3.generate_presigned_url("get_object",
                Params={"Bucket": BUCKET, "Key": b["key"]}, ExpiresIn=3600)})

        if rk.startswith("GET /coach") or rk.startswith("POST /coach"):
            if not _is_coach(event): return _resp(403, {"error": "coaches only"})
        if rk == "POST /coach/athletes/birthday":   # v64.0 — coach sets/clears an athlete's birthday
            b = _body(event); a = b.get("athleteSub") or ""
            if not a: return _resp(400, {"error": "athleteSub required"})
            _bd = str(b.get("birthDate") or "").strip()[:10]
            if _bd and not _parse_birth(_bd): return _resp(400, {"error": "birthDate must be YYYY-MM-DD"})
            TABLE.update_item(Key={"PK": f"USER#{a}", "SK": "PROFILE"}, UpdateExpression="SET birthDate = :b",
                              ConditionExpression="attribute_exists(SK)", ExpressionAttributeValues={":b": _bd})
            return _resp(200, {"ok": True, "birthDate": _bd, "age": _age_from_birth(_bd),
                               "nextBirthdayDays": _days_to_birthday(_bd)})
        if rk == "POST /coach/athletes/photo":   # v60.3 — coach uploads a photo for an athlete
            b = _body(event); a = b.get("athleteSub") or ""
            if not a: return _resp(400, {"error": "athleteSub required"})
            key = f"profile/{a}.jpg"
            up = S3.generate_presigned_url("put_object", Params={"Bucket": BUCKET, "Key": key,
                "ContentType": b.get("contentType", "image/jpeg")}, ExpiresIn=900)
            TABLE.update_item(Key={"PK": f"USER#{a}", "SK": "PROFILE"}, UpdateExpression="SET photoKey = :k",
                              ConditionExpression="attribute_exists(SK)", ExpressionAttributeValues={":k": key})
            return _resp(200, {"uploadUrl": up, "key": key})
        if rk == "GET /coach/installs":   # v66 — installs with / without an account, newest first
            if not _is_coach(event): return _resp(403, {"error": "coaches only"})
            q = event.get("queryStringParameters") or {}
            try: days = max(1, min(365, int(q.get("days") or 30)))
            except ValueError: days = 30
            since = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=days)).isoformat()
            r = TABLE.query(IndexName="GSI1", KeyConditionExpression=Key("GSI1PK").eq("INSTALL") & Key("GSI1SK").gte(since), ScanIndexForward=False, Limit=500)
            rows = [{k: it.get(k) for k in ("installId", "firstSeen", "appVersion", "build", "deviceModel", "iosVersion", "locale", "linkedSub", "linkedAt")} for it in r.get("Items", [])]
            linked = sum(1 for x in rows if x.get("linkedSub"))
            return _resp(200, {"days": days, "total": len(rows), "linked": linked, "unlinked": len(rows) - linked, "rows": rows})
        if rk == "POST /coach/athletes/chat-enabled":   # v65.8.1 — {athleteSub, enabled}
            if not _is_coach(event): return _resp(403, {"error": "coaches only"})
            b = _body(event); a = b.get("athleteSub") or ""
            if not a: return _resp(400, {"error": "athleteSub required"})
            try: _chat_set_enabled(a, bool(b.get("enabled")))
            except Exception as e: return _resp(404, {"error": f"athlete not found: {e}"})
            return _resp(200, {"ok": True, "athleteSub": a, "chatEnabled": bool(b.get("enabled"))})
        if rk == "GET /coach/chat":   # v65.8.1 — every thread head under this coach; chatEnabled per athlete
            if not _is_coach(event): return _resp(403, {"error": "coaches only"})
            heads = TABLE.query(IndexName="GSI1", KeyConditionExpression=Key("GSI1PK").eq(f"CHAT#{sub}")).get("Items", [])
            ib = TABLE.query(IndexName="GSI1", KeyConditionExpression=Key("GSI1PK").eq(f"CMTINBOX#{sub}"), ScanIndexForward=False, Limit=200)
            unread = {}
            for c in ib.get("Items", []):
                if c.get("sessionSK") == CHAT_SK:
                    a = c["PK"].replace("USER#", ""); unread[a] = unread.get(a, 0) + 1
            out = []
            for head in heads:
                a = head["PK"].replace("USER#", "")
                p = TABLE.get_item(Key={"PK": f"USER#{a}", "SK": "PROFILE"}).get("Item") or {}
                if p.get("archived"): continue
                out.append({"athleteSub": a, "name": p.get("name") or p.get("username") or "Athlete", "username": p.get("username", ""),
                            "chatEnabled": bool(p.get("chatEnabled")), "photoUrl": _photo_url(p.get("photoKey")),
                            "lastAt": head.get("lastCommentAt"), "lastFrom": head.get("lastCommentBy"), "lastText": head.get("lastText"),
                            "count": int(head.get("commentCount") or 0), "unread": unread.get(a, 0), "athleteUnread": int(head.get("athleteUnread") or 0)})
            out.sort(key=lambda x: (x["unread"] > 0, x["lastAt"] or "", x["chatEnabled"]), reverse=True)
            return _resp(200, {"athletes": out, "unreadTotal": sum(unread.values())})
        if rk == "GET /coach/comments/inbox":   # v59 — athlete messages the coach hasn't opened, newest first
            r = TABLE.query(IndexName="GSI1", KeyConditionExpression=Key("GSI1PK").eq(f"CMTINBOX#{sub}"),
                            ScanIndexForward=False, Limit=100)
            out = []
            for c in r.get("Items", []):
                out.append({"athleteSub": c["PK"].replace("USER#", ""), "authorName": c.get("authorName", ""),
                            "sessionSK": c.get("sessionSK"), "sessionTitle": c.get("sessionTitle", ""),
                            "scheduledDate": c.get("scheduledDate", ""), "planTitle": c.get("planTitle", ""),
                            "text": c.get("text", ""), "createdAt": c.get("createdAt", "")})
            return _resp(200, {"unread": out, "count": len(out)})
        if rk == "GET /coach/comments":   # v59 — full thread; opening it clears those messages from the inbox
            q = event.get("queryStringParameters") or {}
            a, ssk = q.get("athleteSub") or "", q.get("sessionSK") or ""
            if not a or not _thread_sk_ok(ssk): return _resp(400, {"error": "athleteSub and sessionSK required"})   # v65.8
            thread, raw = _comment_thread(a, ssk)
            now = datetime.datetime.now(datetime.timezone.utc).isoformat()
            for c in raw:
                if c.get("author") == "athlete" and not c.get("readByCoachAt"):
                    TABLE.update_item(Key={"PK": c["PK"], "SK": c["SK"]},
                        UpdateExpression="SET readByCoachAt = :t REMOVE GSI1PK, GSI1SK", ExpressionAttributeValues={":t": now})
            sess = TABLE.get_item(Key={"PK": f"USER#{a}", "SK": ssk}).get("Item") or {}
            return _resp(200, {"athleteSub": a, "sessionSK": ssk, "comments": thread,
                               "session": {k: sess.get(k) for k in ("title", "coachTitle", "planTitle", "scheduledDate", "logStatus",
                                           "logResultText", "logComment", "logTimeSeconds", "loggedAt", "rawText")}})
        if rk == "POST /coach/comments":   # v59
            b = _body(event)
            a, ssk = b.get("athleteSub") or "", b.get("sessionSK") or ""
            if not a or not _thread_sk_ok(ssk): return _resp(400, {"error": "athleteSub and sessionSK required"})   # v65.8
            row = _comment_add(a, ssk, "coach", sub, b.get("text"))
            if not row: return _resp(404, {"error": "session not found or empty text"})
            return _resp(200, {"ok": True, "comment": {k: row.get(k) for k in ("SK", "author", "authorName", "text", "createdAt")}})
        if rk == "POST /coach/sessions/update":
            b = _body(event)
            a = b["athleteSub"]; sk = b["sessionSK"]
            item = TABLE.get_item(Key={"PK": f"USER#{a}", "SK": sk}).get("Item")
            if not item: return _resp(404, {"error": "session not found"})
            if b.get("delete"):
                TABLE.delete_item(Key={"PK": f"USER#{a}", "SK": sk})
                if b.get("notify"):
                    _notify(a, "Schedule updated",
                            f"{item.get('title','A workout')} on {item.get('scheduledDate','')} was removed by your coach")
                return _resp(200, {"ok": True, "deleted": True})
            sets = []; vals = {}
            if "rawText" in b:
                new_raw = b["rawText"]
                st, bench = stype_bench(new_raw)
                sets += ["rawText = :r", "prescriptions = :p", "sessionType = :st"]
                vals[":r"] = new_raw; vals[":p"] = [parse_cell(new_raw)]; vals[":st"] = st
                item["rawText"] = new_raw
            # v42-movement-fix: body sessionType wins over stype_bench guess;
            # prescriptions carry the final type's movement
            _bst = b.get("sessionType")
            if _bst in ("run", "swim", "bike", "row", "brick", "strength", "rest", "conditioning"):
                if "rawText" in b:
                    vals[":st"] = _bst
                else:
                    sets.append("sessionType = :st"); vals[":st"] = _bst
            _fin = vals.get(":st") or item.get("sessionType")
            _mv = {"swim": "Swim", "bike": "Bike", "row": "Row", "brick": "Brick", "strength": "Strength",
                   "conditioning": "Conditioning"}.get(_fin)
            if _mv and ":p" in vals:
                for _pp in vals[":p"]:
                    if _pp.get("movement") in (None, "Run"):
                        _pp["movement"] = _mv
            if b.get("title"):
                sets += ["title = :t", "coachTitle = :t"]
                vals[":t"] = b["title"]
                item["title"] = b["title"]
            if sets:
                sets.append("coachEdited = :ce"); vals[":ce"] = True
                TABLE.update_item(Key={"PK": f"USER#{a}", "SK": sk},
                    UpdateExpression="SET " + ", ".join(sets),
                    ExpressionAttributeValues=vals)
            new_sk = None
            if b.get("newDate") and b["newDate"] != item.get("scheduledDate"):
                new_sk = _move(a, sk, b["newDate"])
            if b.get("notify"):
                _notify(a, "Coach updated your workout",
                        f"{item.get('title','Workout')} \u00b7 {b.get('newDate') or item.get('scheduledDate','')}")
            return _resp(200, {"ok": True, "newSessionSK": new_sk})
        if rk == "POST /coach/sessions/create":
            b = _body(event)
            a = b["athleteSub"]; date = b["date"]; raw = b["rawText"]
            st, bench = stype_bench(raw)
            if b.get("sessionType") in ("run", "swim", "bike", "row", "brick", "strength", "rest", "conditioning"):
                st = b["sessionType"]
            title = b.get("title") or athlete_title(None, "", st, raw)
            eid = None
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{a}") &
                            Key("SK").begins_with("ENROLLMENT#"))
            for e in r.get("Items", []):
                if e.get("planId") == "coach-extras" and e.get("status") == "active":
                    eid = e["enrollmentId"]; break
            if not eid:
                eid = str(uuid.uuid4())
                TABLE.put_item(Item={"PK": f"USER#{a}", "SK": f"ENROLLMENT#{eid}",
                    "itemType": "ENROLLMENT", "enrollmentId": eid, "planId": "coach-extras",
                    "planTitle": "Coach Extras", "startDate": date, "status": "active",
                    "coachManaged": True, "GSI1PK": f"COACH#{sub}",
                    "GSI1SK": f"ATHLETE#{a}#ENROLLMENT#{eid}",
                    "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()})
            TABLE.put_item(Item={"PK": f"USER#{a}", "SK": f"SCHED#{date}#{uuid.uuid4()}",
                "itemType": "SCHED", "enrollmentId": eid, "planId": "coach-extras",
                "planTitle": "Coach Extras", "scheduledDate": date, "title": title,
                "coachTitle": f"Coach add \u00b7 {date}", "sessionType": st, "rawText": raw,
                "prescriptions": [parse_cell(raw)], "coachManaged": True, "logStatus": "pending"})
            if b.get("notify"):
                _notify(a, "New workout from Coach Greg", f"{title} \u00b7 {date}")
            return _resp(200, {"ok": True, "enrollmentId": eid, "title": title})
        if rk == "GET /coach/results":
            q = event.get("queryStringParameters") or {}
            a = q.get("athleteSub")
            if not a: return _resp(400, {"error": "athleteSub required"})
            items, _cnt = _sched_q(a, q.get("from"), q.get("to"))
            done = [i for i in items if i.get("logStatus") in ("complete", "missed")]
            done.sort(key=lambda x: str(x.get("loggedAt", x.get("scheduledDate",""))), reverse=True)
            keep = ("SK","scheduledDate","title","planTitle","logStatus","logResultText",
                    "logComment","logTimeSeconds","logPhotoKeys","loggedAt","rawText")
            return _resp(200, {"results": [{k: i.get(k) for k in keep if k in i} for i in done[:100]]})
        if rk == "GET /coach/benchmarks":
            q = event.get("queryStringParameters") or {}
            a = q.get("athleteSub")
            if not a: return _resp(400, {"error": "athleteSub required"})
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{a}") &
                            Key("SK").begins_with("BENCH#"))
            bench = sorted(r.get("Items", []), key=lambda x: str(x.get("dateISO","")), reverse=True)
            return _resp(200, {"benchmarks": bench})
        if rk == "GET /me/benchmarks":
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}") &
                            Key("SK").begins_with("BENCH#"))
            bench = sorted(r.get("Items", []), key=lambda x: str(x.get("dateISO","")), reverse=True)
            return _resp(200, {"benchmarks": bench})
        if rk == "POST /me/benchmarks":
            b = _body(event)
            movement = b["movement"]
            date_iso = b.get("dateISO") or datetime.date.today().isoformat()
            TABLE.put_item(Item={"PK": f"USER#{sub}", "SK": f"BENCH#{movement}#{date_iso}",
                "itemType": "BENCH", "movement": movement, "kind": b.get("kind","oneRepMax"),
                "value": b["value"], "unit": b.get("unit",""),
                "enteredValue": b.get("enteredValue"), "enteredReps": b.get("enteredReps"),
                "dateISO": date_iso, "source": b.get("source","app"),
                "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()})
            if b.get("kind") == "timeTrial":   # v64.7: one row per time trial
                try:
                    for _t in _bench_twins(sub, movement, date_iso, b.get("value"), only_origin="timeTrialLog"):
                        if _t["SK"] != f"BENCH#{movement}#{date_iso}":
                            TABLE.delete_item(Key={"PK": _t["PK"], "SK": _t["SK"]})
                            print(f"[v64.7] removed server copy {_t['SK']} (phone uploaded its own) sub {sub}")
                except Exception as e: print(f"[v64.7] twin cleanup failed (non-fatal): {e}")
            return _resp(200, {"ok": True})
        if rk == "DELETE /me/benchmarks":  # v56-benchmark-delete
            b = _body(event)
            movement = b.get("movement")
            date_iso = b.get("dateISO")
            if not movement or not date_iso:
                return _resp(400, {"error": "movement and dateISO required"})
            _gone = TABLE.get_item(Key={"PK": f"USER#{sub}", "SK": f"BENCH#{movement}#{date_iso}"}).get("Item") or {}   # v64.7
            TABLE.delete_item(Key={"PK": f"USER#{sub}", "SK": f"BENCH#{movement}#{date_iso}"})
            try:   # v64.7: deleted stays deleted
                for _t in _bench_twins(sub, movement, date_iso, _gone.get("value"), only_origin="timeTrialLog"):
                    TABLE.delete_item(Key={"PK": _t["PK"], "SK": _t["SK"]})
                    print(f"[v64.7] removed server copy {_t['SK']} (athlete deleted the benchmark) sub {sub}")
            except Exception as e: print(f"[v64.7] twin cleanup failed (non-fatal): {e}")
            return _resp(200, {"ok": True, "deleted": f"BENCH#{movement}#{date_iso}"})
        if rk == "GET /coach/enrollments":
            q = event.get("queryStringParameters") or {}
            a = q.get("athleteSub")
            if not a: return _resp(400, {"error": "athleteSub required"})
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{a}") &
                            Key("SK").begins_with("ENROLLMENT#"))
            return _resp(200, {"enrollments": r.get("Items", [])})
        if rk == "GET /coach/invites":
            r = TABLE.scan(FilterExpression="itemType = :t AND coachSub = :c AND #u = :f",
                ExpressionAttributeNames={"#u": "used"},
                ExpressionAttributeValues={":t": "INVITE", ":c": sub, ":f": False})
            inv = [{"code": i["PK"].replace("INVITE#", ""), "username": i.get("username", ""),
                    "createdAt": i.get("createdAt", "")} for i in r.get("Items", [])]
            inv.sort(key=lambda x: x["createdAt"], reverse=True)
            return _resp(200, {"invites": inv})
        if rk == "POST /coach/enrollments/end":
            b = _body(event)
            a = b["athleteSub"]; eid = b["enrollmentId"]
            enr = TABLE.get_item(Key={"PK": f"USER#{a}", "SK": f"ENROLLMENT#{eid}"}).get("Item")
            if not enr: return _resp(404, {"error": "enrollment not found"})
            r = {"Items": _sched_all(a)}   # v65.4: all pages
            removed = 0
            with TABLE.batch_writer() as bw:
                for it in r.get("Items", []):
                    if it.get("enrollmentId") == eid and it.get("logStatus", "pending") == "pending":
                        bw.delete_item(Key={"PK": it["PK"], "SK": it["SK"]})
                        removed += 1
            TABLE.update_item(Key={"PK": f"USER#{a}", "SK": f"ENROLLMENT#{eid}"},
                UpdateExpression="SET #s = :e", ExpressionAttributeNames={"#s": "status"},
                ExpressionAttributeValues={":e": "ended"})
            pid = enr.get("planId")
            if pid:
                subitem = TABLE.get_item(Key={"PK": f"USER#{a}", "SK": f"SUB#{pid}"}).get("Item")
                if subitem and subitem.get("enrollmentId") == eid and subitem.get("status") == "active":
                    TABLE.update_item(Key={"PK": f"USER#{a}", "SK": f"SUB#{pid}"},
                        UpdateExpression="SET #s = :e, autoRenew = :f",
                        ExpressionAttributeNames={"#s": "status"},
                        ExpressionAttributeValues={":e": "ended", ":f": False})
            if b.get("notify"):
                _notify(a, "Training plan ended",
                        f"{enr.get('planTitle','A plan')} was ended by your coach - logged work stays on your calendar")
            return _resp(200, {"ok": True, "sessionsRemoved": removed})
        if rk == "POST /coach/athletes/tags":   # v59.4 — coach-defined groups on the athlete profile
            b = _body(event)
            a = b.get("athleteSub") or ""
            tags = [str(t).strip()[:40] for t in (b.get("tags") or []) if str(t).strip()]
            tags = list(dict.fromkeys(tags))[:20]
            if not a: return _resp(400, {"error": "athleteSub required"})
            TABLE.update_item(Key={"PK": f"USER#{a}", "SK": "PROFILE"},
                UpdateExpression="SET tags = :t", ConditionExpression="attribute_exists(SK)",
                ExpressionAttributeValues={":t": tags})
            return _resp(200, {"ok": True, "tags": tags})
        if rk == "POST /coach/athletes/archive":
            b = _body(event)
            a = b["athleteSub"]; arch = bool(b.get("archive", True))
            prof = TABLE.get_item(Key={"PK": f"USER#{a}", "SK": "PROFILE"}).get("Item") or {}
            uname = prof.get("username")
            if not uname: return _resp(404, {"error": "athlete profile not found"})
            if arch: IDP.admin_disable_user(UserPoolId=POOL_ID, Username=uname)
            else: IDP.admin_enable_user(UserPoolId=POOL_ID, Username=uname)
            TABLE.update_item(Key={"PK": f"USER#{a}", "SK": "PROFILE"},
                UpdateExpression="SET archived = :v",
                ExpressionAttributeValues={":v": arch})
            return _resp(200, {"ok": True, "archived": arch})
        if rk == "POST /coach/enrollments/reschedule":   # v64.4 — coach edits an athlete's training days
            b = _body(event); a = b.get("athleteSub") or ""
            if not a: return _resp(400, {"error": "athleteSub required"})
            out, err = _reschedule_enrollment(a, str(b.get("enrollmentId") or ""), b.get("chosenWeekdays"))
            return _resp(400 if err else 200, out if out else {"error": err})
        if rk == "POST /coach/plans/delete":   # v64.1 — remove a program; blocked while anyone is actively on it
            b = _body(event); pid = str(b.get("planId") or "").strip(); force = bool(b.get("force"))
            if not pid: return _resp(400, {"error": "planId required"})
            if pid in ("my-workouts", "coach-extras", "c2-wod"): return _resp(400, {"error": f"{pid} is a system plan"})
            meta = TABLE.get_item(Key={"PK": f"PLAN#{pid}", "SK": "META"}).get("Item")
            if not meta: return _resp(404, {"error": "plan not found"})
            # who is on it
            enr, lek = [], None
            while True:
                kw = {"FilterExpression": Attr("SK").begins_with("ENROLLMENT#") & Attr("planId").eq(pid)}
                if lek: kw["ExclusiveStartKey"] = lek
                sc = TABLE.scan(**kw); enr += sc.get("Items", []); lek = sc.get("LastEvaluatedKey")
                if not lek: break
            active = [e for e in enr if e.get("status") == "active"]
            def _nm(e):
                p = TABLE.get_item(Key={"PK": e["PK"], "SK": "PROFILE"}).get("Item") or {}
                return p.get("name") or p.get("nickname") or p.get("username") or e["PK"].replace("USER#", "")[:8]
            if active and not force:
                return _resp(409, {"error": "athletes are enrolled", "active": [_nm(e) for e in active],
                                   "title": meta.get("title", ""), "hint": "end their enrollments first, or pass force:true"})
            # delete every PLAN#<pid> row
            n, lek = 0, None
            while True:
                kw = {"KeyConditionExpression": Key("PK").eq(f"PLAN#{pid}")}
                if lek: kw["ExclusiveStartKey"] = lek
                q = TABLE.query(**kw)
                with TABLE.batch_writer() as bw:
                    for it in q.get("Items", []):
                        bw.delete_item(Key={"PK": it["PK"], "SK": it["SK"]}); n += 1
                lek = q.get("LastEvaluatedKey")
                if not lek: break
            # forced: mark active enrollments ended so the app stops expecting sessions
            ended = 0
            if force:
                for e in active:
                    TABLE.update_item(Key={"PK": e["PK"], "SK": e["SK"]}, UpdateExpression="SET #s = :e, endedReason = :r",
                                      ExpressionAttributeNames={"#s": "status"}, ExpressionAttributeValues={":e": "ended", ":r": "plan-deleted"}); ended += 1
            print(f"v64.1 plan delete {pid} '{meta.get('title','')}' rows={n} enrollmentsEnded={ended} by {sub}")
            return _resp(200, {"ok": True, "planId": pid, "title": meta.get("title", ""), "rowsDeleted": n,
                               "enrollmentsEnded": ended, "historyKept": len(enr) - len(active)})
        if rk == "POST /coach/plans/rename":
            b = _body(event)
            pid = b["planId"]; new_title = (b.get("title") or "").strip()
            if not new_title: return _resp(400, {"error": "title required"})
            meta = TABLE.get_item(Key={"PK": f"PLAN#{pid}", "SK": "META"}).get("Item")
            if not meta: return _resp(404, {"error": "plan not found"})
            TABLE.update_item(Key={"PK": f"PLAN#{pid}", "SK": "META"},
                UpdateExpression="SET title = :t, GSI1SK = :g",
                ExpressionAttributeValues={":t": new_title, ":g": f"PLAN#{new_title}"})
            n = 0
            scan_kwargs = {"FilterExpression": "planId = :p AND attribute_exists(planTitle)",
                           "ExpressionAttributeValues": {":p": pid}}
            while True:
                r = TABLE.scan(**scan_kwargs)
                for it in r.get("Items", []):
                    TABLE.update_item(Key={"PK": it["PK"], "SK": it["SK"]},
                        UpdateExpression="SET planTitle = :t",
                        ExpressionAttributeValues={":t": new_title})
                    n += 1
                if "LastEvaluatedKey" not in r: break
                scan_kwargs["ExclusiveStartKey"] = r["LastEvaluatedKey"]
            return _resp(200, {"ok": True, "itemsUpdated": n})
        if rk == "GET /coach/races":
            q = event.get("queryStringParameters") or {}
            a = q.get("athleteSub")
            if not a: return _resp(400, {"error": "athleteSub required"})
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{a}") &
                            Key("SK").begins_with("RACE#"))
            races = [{"raceDate": it.get("raceDate"), "raceName": it.get("raceName"),
                      "source": "coach"} for it in r.get("Items", [])]
            races.sort(key=lambda x: x.get("raceDate") or "9999")
            return _resp(200, {"races": races})
        if rk == "POST /coach/races/add":
            b = _body(event)
            a, d, n = b.get("athleteSub"), b.get("date"), (b.get("name") or "Race").strip()[:60]
            if not a or not d: return _resp(400, {"error": "athleteSub and date required"})
            TABLE.put_item(Item={"PK": f"USER#{a}", "SK": f"RACE#{d}", "itemType": "RACE",
                "raceDate": d, "raceName": n,
                "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()})
            return _resp(200, {"ok": True})
        if rk == "POST /coach/races/remove":
            b = _body(event)
            a, d = b.get("athleteSub"), b.get("date")
            if not a or not d: return _resp(400, {"error": "athleteSub and date required"})
            TABLE.delete_item(Key={"PK": f"USER#{a}", "SK": f"RACE#{d}"})
            return _resp(200, {"ok": True})
        if rk == "POST /coach/athletes/delete":
            b = _body(event)
            asub = b.get("athleteSub", "")
            if not asub: return _resp(400, {"error": "athleteSub required"})
            if asub == sub: return _resp(400, {"error": "cannot delete your own coach account"})
            uname = None
            r = IDP.list_users(UserPoolId=POOL_ID, Filter=f'sub = "{asub}"', Limit=1)
            if r.get("Users"): uname = r["Users"][0]["Username"]
            n_items = 0
            lek = None
            while True:
                kw = {"KeyConditionExpression": Key("PK").eq(f"USER#{asub}")}
                if lek: kw["ExclusiveStartKey"] = lek
                q = TABLE.query(**kw)
                with TABLE.batch_writer() as bw:
                    for it in q.get("Items", []):
                        bw.delete_item(Key={"PK": it["PK"], "SK": it["SK"]}); n_items += 1
                lek = q.get("LastEvaluatedKey")
                if not lek: break
            n_inv = 0
            if uname:
                sc = TABLE.scan(FilterExpression="itemType = :t AND username = :u",
                                ExpressionAttributeValues={":t": "INVITE", ":u": uname})
                with TABLE.batch_writer() as bw:
                    for it in sc.get("Items", []):
                        bw.delete_item(Key={"PK": it["PK"], "SK": it["SK"]}); n_inv += 1
                try: IDP.admin_delete_user(UserPoolId=POOL_ID, Username=uname)
                except Exception as e: print(f"cognito delete: {e}")
            return _resp(200, {"ok": True, "username": uname, "itemsDeleted": n_items, "invitesDeleted": n_inv})
        if rk == "GET /coach/feed":
            cut = (_today() - datetime.timedelta(days=14)).isoformat()
            out, lek = [], None
            while True:
                kw = {"FilterExpression": "begins_with(SK, :s) AND attribute_exists(loggedAt) AND loggedAt >= :c",
                      "ExpressionAttributeValues": {":s": "SCHED#", ":c": cut}}
                if lek: kw["ExclusiveStartKey"] = lek
                r = TABLE.scan(**kw)
                for s in r.get("Items", []):
                    out.append({"sub": s["PK"].replace("USER#", ""), "SK": s["SK"],   # v59.2
                        "title": s.get("coachTitle") or s.get("title", ""),
                        "planTitle": s.get("planTitle", ""),
                        "scheduledDate": s.get("scheduledDate", ""),
                        "loggedAt": s.get("loggedAt", ""),
                        "logStatus": s.get("logStatus", ""),
                        "logTimeSeconds": s.get("logTimeSeconds"),
                        "logResultText": (s.get("logResultText") or "")[:300],
                        "logComment": (s.get("logComment") or "")[:300],
                        "logPhotoKeys": s.get("logPhotoKeys") or [],
                        "commentCount": int(s.get("commentCount") or 0), "lastCommentBy": s.get("lastCommentBy"),  # v59
                        # v65.6 activity link for the dashboard
                        "stravaActivityId": int(s.get("stravaActivityId") or 0) or None,
                        "activitySource": str((s.get("stravaSuggestion") or {}).get("source") or "strava") if s.get("stravaActivityId") else None,
                        "activitySourceName": str((s.get("stravaSuggestion") or {}).get("sourceName") or "") if s.get("stravaActivityId") else None})
                lek = r.get("LastEvaluatedKey")
                if not lek: break
            out.sort(key=lambda x: x["loggedAt"], reverse=True)
            out = out[:50]
            for _r in out:
                _ks = _r.get("logPhotoKeys") or []
                _r["photoUrls"] = [S3.generate_presigned_url("get_object",
                    Params={"Bucket": BUCKET, "Key": _k}, ExpiresIn=21600)
                    for _k in _ks[:4]]
            return _resp(200, {"results": out})
        if rk == "GET /coach/plans/usage":
            usage, lek = {}, None
            while True:
                kw = {"FilterExpression": "begins_with(SK, :e) AND #st = :a",
                      "ExpressionAttributeNames": {"#st": "status"},
                      "ExpressionAttributeValues": {":e": "ENROLLMENT#", ":a": "active"}}
                if lek: kw["ExclusiveStartKey"] = lek
                r = TABLE.scan(**kw)
                for e in r.get("Items", []):
                    pid = e.get("planId")
                    if not pid: continue
                    u = usage.setdefault(pid, {"assigned": 0, "athlete": 0})
                    u["assigned" if e.get("coachManaged") else "athlete"] += 1
                lek = r.get("LastEvaluatedKey")
                if not lek: break
            return _resp(200, {"usage": usage})
        if rk == "GET /coach/athletes/all":
            users, pag = [], None
            while True:
                kw = {"UserPoolId": POOL_ID, "Limit": 60}
                if pag: kw["PaginationToken"] = pag
                r = IDP.list_users(**kw)
                users += r.get("Users", [])
                pag = r.get("PaginationToken")
                if not pag: break
            today_s = _today().isoformat()
            out = []
            for u in users:
                attrs = {a["Name"]: a["Value"] for a in u.get("Attributes", [])}
                asub = attrs.get("sub")
                if not asub: continue
                prof = TABLE.get_item(Key={"PK": f"USER#{asub}", "SK": "PROFILE"}).get("Item") or {}
                # v61: integration link rows (written by getfit-strava / getfit-whoop)
                strava_row = TABLE.get_item(Key={"PK": f"USER#{asub}", "SK": "STRAVA"}).get("Item") or {}
                whoop_row = TABLE.get_item(Key={"PK": f"USER#{asub}", "SK": "WHOOP"}).get("Item") or {}
                health_row = TABLE.get_item(Key={"PK": f"USER#{asub}", "SK": "HEALTH"}).get("Item") or {}   # v65.6
                enr = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{asub}") &
                                  Key("SK").begins_with("ENROLLMENT#")).get("Items", [])
                sched = _sched_all(asub)   # v65.4: all pages
                logged = sum(1 for s in sched if s.get("logStatus", "pending") != "pending")
                missed = sum(1 for s in sched if s.get("logStatus", "pending") == "pending"
                             and (s.get("scheduledDate") or "9999") < today_s)
                cd = u.get("UserCreateDate")
                out.append({"username": u["Username"], "sub": asub,
                    "name": prof.get("name") or attrs.get("preferred_username") or u["Username"],
                    "email": prof.get("email") or attrs.get("email", ""),
                    "createdAt": cd.isoformat() if hasattr(cd, "isoformat") else str(cd or ""),
                    "enabled": u.get("Enabled", True),
                    "coached": bool(prof.get("GSI1PK")),
                    "provider": prof.get("provider", ""),
                    "activePlans": [e.get("planTitle", "?") for e in enr if e.get("status") == "active"],
                    "logged": logged, "missed": missed,
                    # v58-last-seen
                    "selfSignup": bool(prof.get("selfSignup")),
                    "firstSeenAt": prof.get("firstSeenAt", ""),
                    "lastSeenAt": prof.get("lastSeenAt", ""),
                    "lastAppVersion": prof.get("lastAppVersion", ""),
                    "lastAppBuild": prof.get("lastAppBuild", ""),
                    "lastOSVersion": prof.get("lastOSVersion", ""),
                    "lastDeviceModel": prof.get("lastDeviceModel", ""),
                    # v59.4 groups + archive
                    "tags": [str(t) for t in (prof.get("tags") or [])],
                    "archived": bool(prof.get("archived")),
                    "photoUrl": _photo_url(prof.get("photoKey")),   # v60.3
                    # v64.0 birthdays
                    "birthDate": prof.get("birthDate", ""),
                    "age": _age_from_birth(prof.get("birthDate")),
                    "nextBirthdayDays": _days_to_birthday(prof.get("birthDate")),
                    # v61 integrations
                    "stravaLinked": bool(strava_row),
                    # v64.3 strava health for the Members column
                    "stravaLastEventAt": (strava_row or {}).get("lastEventAt"),
                    "stravaLastReconcileAt": (strava_row or {}).get("lastReconcileAt"),
                    "stravaLastMatched": {k: (strava_row or {}).get("lastMatched", {}).get(k) for k in ("date", "type", "at")} if (strava_row or {}).get("lastMatched") else None,
                    "stravaLastUnmatched": {k: (strava_row or {}).get("lastUnmatched", {}).get(k) for k in ("date", "reason", "at")} if (strava_row or {}).get("lastUnmatched") else None,
                    "stravaConnectedAt": _link_ts(strava_row),
                    "whoopLinked": bool(whoop_row),
                    "whoopConnectedAt": _link_ts(whoop_row),
                    # v65.6 Apple Health (row written by getfit-strava v5.7)
                    "healthLinked": bool(health_row),
                    "healthConnectedAt": _link_ts(health_row),
                    "healthWatchPaired": bool(health_row.get("watchPaired")),
                    "healthLastSeenAt": int(health_row.get("lastSeenAt") or 0) or None,
                    "healthSourceNames": [str(x) for x in (health_row.get("sourceNames") or [])][:10]})
            out.sort(key=lambda x: x["createdAt"], reverse=True)
            return _resp(200, {"athletes": out})
        if rk == "GET /coach/billing":   # v65
            if not _is_coach(event): return _resp(403, {"error": "coaches only"})
            ents, kw = [], {"FilterExpression": Attr("itemType").eq("entitlement")}
            while True:
                r = TABLE.scan(**kw); ents += r.get("Items", [])
                if not r.get("LastEvaluatedKey"): break
                kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
            ex, kw = [], {"FilterExpression": Attr("SK").eq("PROFILE") & Attr("billingExempt").eq(True), "ProjectionExpression": "PK, #n, username", "ExpressionAttributeNames": {"#n": "name"}}
            while True:
                r = TABLE.scan(**kw); ex += r.get("Items", [])
                if not r.get("LastEvaluatedKey"): break
                kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
            cfg = TABLE.get_item(Key={"PK": "CONFIG", "SK": "BILLING"}).get("Item") or {}
            return _resp(200, {"mode": _billing_mode(), "config": cfg,
                               "exempt": [{"sub": p["PK"][5:], "name": p.get("name"), "username": p.get("username")} for p in ex],
                               "entitlements": [{"sub": e["PK"][5:], **_ent_clean(e)} for e in ents]})
        if rk == "POST /coach/billing/mode":   # v65: {"mode": "paid" | "free"}
            if not _is_coach(event): return _resp(403, {"error": "coaches only"})
            b = _body(event); mode = b.get("mode")
            if mode not in ("paid", "free"): return _resp(400, {"error": "mode must be paid or free"})
            _cur = _billing_config()["config"]
            try: _mpb = int(b.get("minPaidBuild") or _cur.get("minPaidBuild") or 28)
            except (TypeError, ValueError): return _resp(400, {"error": "minPaidBuild must be an integer"})
            TABLE.put_item(Item={"PK": "CONFIG", "SK": "BILLING", "itemType": "config", "mode": mode, "minPaidBuild": _mpb, "updatedAt": _iso_now(), "updatedBy": sub})
            return _resp(200, {"ok": True, "mode": mode, "minPaidBuild": _mpb})
        if rk == "POST /coach/athletes/billing-exempt":   # v65: {"athleteSub": "...", "exempt": true|false}
            if not _is_coach(event): return _resp(403, {"error": "coaches only"})
            b = _body(event); asub = b.get("athleteSub")
            if not asub: return _resp(400, {"error": "athleteSub required"})
            TABLE.update_item(Key={"PK": f"USER#{asub}", "SK": "PROFILE"}, UpdateExpression="SET billingExempt = :e, billingExemptAt = :t, billingExemptBy = :b",
                              ExpressionAttributeValues={":e": bool(b.get("exempt", True)), ":t": _iso_now(), ":b": sub})
            return _resp(200, {"ok": True, "athleteSub": asub, "exempt": bool(b.get("exempt", True))})
        if rk == "POST /coach/subscriptions/grant":
            b = _body(event)
            out, err = create_subscription(b["athleteSub"], b["planId"], b["startDate"],
                                           b.get("chosenWeekdays"), coach_managed=True, coach_sub=sub)
            return _resp(400, {"error": err}) if err else _resp(200, out)
        if rk == "GET /coach/plans":
            _items, _kw = [], {"FilterExpression": "itemType = :t AND SK = :m",  # plansfix-v1-paginate
                               "ExpressionAttributeValues": {":t": "PLAN", ":m": "META"}}
            while True:
                r = TABLE.scan(**_kw)
                _items += r.get("Items", [])
                if "LastEvaluatedKey" not in r: break
                _kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
            plans = sorted(_items, key=lambda p: p.get("title",""))
            return _resp(200, {"plans": [{
                "planId": p["planId"], "title": p["title"],
                "category": p.get("category","run"), "durationWeeks": p.get("durationWeeks",0),
                "isFloatingSchedule": p.get("isFloatingSchedule",False),
                "isPublished": p.get("isPublished",False),
                "accessModel": p.get("accessModel","oneTime"),
                "priceMonthly": p.get("priceMonthly"), "productId": p.get("productId"),   # v65.1
                "author": p.get("author","")} for p in plans]})
        if rk == "POST /coach/plans/publish":
            b = _body(event)
            pid = b["planId"]; pub = bool(b.get("publish"))
            meta = TABLE.get_item(Key={"PK": f"PLAN#{pid}", "SK": "META"}).get("Item")
            if not meta: return _resp(404, {"error": "plan not found"})
            if pub:
                TABLE.update_item(Key={"PK": f"PLAN#{pid}", "SK": "META"},
                    UpdateExpression="SET isPublished = :t, GSI1PK = :m, GSI1SK = :s",
                    ExpressionAttributeValues={":t": True, ":m": "MARKETPLACE",
                                               ":s": f"PLAN#{meta.get('title','')}"})
            else:
                TABLE.update_item(Key={"PK": f"PLAN#{pid}", "SK": "META"},
                    UpdateExpression="SET isPublished = :f REMOVE GSI1PK, GSI1SK",
                    ExpressionAttributeValues={":f": False})
            return _resp(200, {"ok": True, "planId": pid, "isPublished": pub})
        if rk == "GET /coach/athletes":
            r = TABLE.query(IndexName="GSI1",
                            KeyConditionExpression=Key("GSI1PK").eq(f"COACH#{sub}"))
            return _resp(200, {"assignments": r.get("Items", [])})
        if rk == "POST /coach/assign":
            b = _body(event)
            start_str = b.get("startDate")
            if b.get("raceDate") and not start_str:
                start_str, rerr = _race_start(b["planId"], b["raceDate"], b.get("chosenWeekdays"))
                if rerr: return _resp(400, {"error": rerr})
            out, err = materialize(b["athleteSub"], b["planId"], start_str,
                                   b.get("chosenWeekdays"), True, coach_sub=sub)
            if not err and b.get("raceDate"):
                out["computedStart"] = start_str
                upd = "SET raceDate = :r"; vals = {":r": b["raceDate"]}
                if b.get("raceName"):
                    upd += ", raceName = :n"; vals[":n"] = b["raceName"]
                TABLE.update_item(Key={"PK": f"USER#{b['athleteSub']}", "SK": f"ENROLLMENT#{out['enrollmentId']}"},
                    UpdateExpression=upd, ExpressionAttributeValues=vals)
            if not err and b.get("notify"):
                if b.get("raceName") and b.get("raceDate"):
                    _notify(b["athleteSub"], "New training plan from Coach Greg",
                            f"{out.get('sessionsCreated',0)} sessions targeting {b['raceName']} on {b['raceDate']}")
                else:
                    _notify(b["athleteSub"], "New training plan from Coach Greg",
                            f"{out.get('sessionsCreated',0)} sessions starting {out.get('firstSession','')}")
            return _resp(404, {"error": err}) if err else _resp(200, out)
        if rk == "GET /coach/schedule":
            q = event.get("queryStringParameters") or {}
            a = q.get("athleteSub")
            if not a: return _resp(400, {"error": "athleteSub required"})
            items, count = _sched_q(a, q.get("from"), q.get("to"))
            return _resp(200, {"sessions": items, "count": count})
        if rk == "POST /coach/move":
            b = _body(event)
            nsk = _move(b["athleteSub"], b["sessionSK"], b["newDate"])
            return _resp(404, {"error": "not found"}) if not nsk else _resp(200, {"ok": True, "newSessionSK": nsk})
        if rk == "POST /coach/plans/addweek":  # v53-add-week
            b = _body(event)
            pid = b.get("planId")
            if not pid: return _resp(400, {"error": "planId required"})
            meta = TABLE.get_item(Key={"PK": f"PLAN#{pid}", "SK": "META"}).get("Item")
            if not meta: return _resp(404, {"error": "plan not found"})
            nw = int(meta.get("durationWeeks", 0)) + 1
            TABLE.update_item(Key={"PK": f"PLAN#{pid}", "SK": "META"},
                UpdateExpression="SET durationWeeks = :w",
                ExpressionAttributeValues={":w": nw})
            return _resp(200, {"ok": True, "durationWeeks": nw})
        if rk == "POST /coach/plans/reparse":  # v64.9: re-run the cell parser over a plan (dry-run unless apply)
            b = _body(event)
            pid = b.get("planId")
            if not pid: return _resp(400, {"error": "planId required"})
            _apply = bool(b.get("apply")); _incl = bool(b.get("includeSchedule")); _all = bool(b.get("rewriteAll"))
            _retype = bool(b.get("retype"))   # v64.10
            def _rp_keyword_type(raw):
                _first = str(raw).strip().split("\n", 1)[0].lower()
                _km = _TYPE_RE.match(_first)
                if not _km: return None
                for _k, _st in _TYPE_KEYWORDS:
                    if _km.group(1).lower() == _k: return None if _st == "run" else _st
                return None
            meta = TABLE.get_item(Key={"PK": f"PLAN#{pid}", "SK": "META"}).get("Item")
            if not meta: return _resp(404, {"error": "plan not found"})
            _cat = meta.get("category")
            _mvmap = {"swim": "Swim", "bike": "Bike", "row": "Row", "brick": "Brick", "strength": "Strength", "conditioning": "Conditioning"}
            def _rp_refs(pl):
                return sorted({str((p.get("intensity") or {}).get("benchmarkRef"))
                               for p in (pl or []) if isinstance(p, dict) and p.get("intensity")})
            def _rp_row(row):
                raw = str(row.get("rawText") or "")
                if not raw.strip(): return None
                st, bench = stype_bench(raw)
                pres = parse_cell_multi(raw, _cat)
                _tb = row.get("sessionType"); _ta = _tb
                if _retype and _tb != "timeTrial":
                    _kt = _rp_keyword_type(raw)
                    if _kt and _kt != _tb: _ta = _kt
                _mv = _mvmap.get(_ta)
                if _mv:
                    for _pp in (pres or []):
                        if isinstance(_pp, dict) and _pp.get("movement") in (None, "Run"): _pp["movement"] = _mv
                rb, ra = _rp_refs(row.get("prescriptions")), _rp_refs(pres)
                if bench not in TT_DISTANCE_M: bench = None   # v64.9.1: never stamp an unknown ref ("4 mile tt")
                bb, ba = row.get("establishesBenchmark"), (bench or row.get("establishesBenchmark"))
                changed = rb != ra or bb != ba or _ta != _tb
                if not changed and not _all: return None
                sets, vals = ["prescriptions = :p", "reparsedAt = :ra"], {":p": pres, ":ra": _now_iso() if "_now_iso" in globals() else __import__("datetime").datetime.utcnow().isoformat() + "Z"}
                if bench and bb != bench:
                    sets += ["establishesBenchmark = :eb", "sessionType = :st"]; vals[":eb"] = bench; vals[":st"] = "timeTrial"
                elif _ta != _tb:   # v64.10 retype
                    _ct = str(row.get("coachTitle") or ""); _lab = _ct.split(" \u00b7 ", 1)[1] if " \u00b7 " in _ct else ""
                    sets += ["sessionType = :st", "title = :t"]; vals[":st"] = _ta; vals[":t"] = athlete_title(_cat, _lab, _ta, raw)
                return {"PK": row["PK"], "SK": row["SK"], "weekNumber": row.get("weekNumber"), "dayOffset": row.get("dayOffset"),
                        "date": row["SK"].split("#")[1] if row["SK"].startswith("SCHED#") else None,
                        "refsBefore": rb, "refsAfter": ra, "benchBefore": bb, "benchAfter": ba,
                        "typeBefore": _tb, "typeAfter": _ta, "changed": changed,
                        "_sets": sets, "_vals": vals}
            rows = []
            kw = dict(KeyConditionExpression=Key("PK").eq(f"PLAN#{pid}") & Key("SK").begins_with("SESSION#"))
            while True:
                r = TABLE.query(**kw); rows += r.get("Items", [])
                if not r.get("LastEvaluatedKey"): break
                kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
            sched = []
            if _incl:
                _rp_today = _today().isoformat()   # v64.9.2: was `_today = ...`, which shadowed the function for the whole handler
                kw = dict(FilterExpression=Attr("SK").begins_with("SCHED#") & Attr("planId").eq(pid))
                while True:
                    r = TABLE.scan(**kw)
                    sched += [x for x in r.get("Items", []) if x["SK"].split("#")[1] > _rp_today and not x.get("loggedAt")]
                    if not r.get("LastEvaluatedKey"): break
                    kw["ExclusiveStartKey"] = r["LastEvaluatedKey"]
            out = {"planId": pid, "title": meta.get("title"), "apply": _apply, "sessionsScanned": len(rows),
                   "schedScanned": len(sched), "changes": [], "written": 0}
            for row in rows + sched:
                ch = _rp_row(row)
                if not ch: continue
                if _apply:
                    TABLE.update_item(Key={"PK": ch["PK"], "SK": ch["SK"]},
                                      UpdateExpression="SET " + ", ".join(ch["_sets"]),
                                      ExpressionAttributeValues=ch["_vals"])
                    out["written"] += 1
                ch.pop("_sets"); ch.pop("_vals"); ch.pop("PK")
                if ch["changed"]: out["changes"].append(ch)
            out["changed"] = len(out["changes"])
            return _resp(200, out)
        if rk == "POST /coach/plans/session/update":  # v51-plan-edit
            b = _body(event)
            pid = b.get("planId"); psk = b.get("sessionSK")
            if not pid or not psk or not psk.startswith("SESSION"):
                return _resp(400, {"error": "planId + sessionSK required"})
            item = TABLE.get_item(Key={"PK": f"PLAN#{pid}", "SK": psk}).get("Item")
            if not item: return _resp(404, {"error": "plan session not found"})
            meta = TABLE.get_item(Key={"PK": f"PLAN#{pid}", "SK": "META"}).get("Item") or {}
            sets = []; vals = {}
            if "rawText" in b:
                new_raw = b["rawText"]
                st, bench = stype_bench(new_raw)
                sets += ["rawText = :r", "prescriptions = :p", "sessionType = :st"]
                vals[":r"] = new_raw
                vals[":p"] = parse_cell_multi(new_raw, meta.get("category"))
                vals[":st"] = st
            _bst = b.get("sessionType")
            if _bst in ("run", "swim", "bike", "row", "brick", "strength", "rest", "conditioning"):
                if "rawText" in b: vals[":st"] = _bst
                else: sets.append("sessionType = :st"); vals[":st"] = _bst
            _fin = vals.get(":st") or item.get("sessionType")
            _mv = {"swim": "Swim", "bike": "Bike", "row": "Row", "brick": "Brick", "strength": "Strength",
                   "conditioning": "Conditioning"}.get(_fin)
            if _mv and ":p" in vals:
                for _pp in (vals[":p"] or []):
                    if isinstance(_pp, dict) and _pp.get("movement") in (None, "Run"):
                        _pp["movement"] = _mv
            if b.get("title"):
                sets.append("title = :t"); vals[":t"] = b["title"]
            _nd = b.get("newDayOffset")  # v52-plan-move
            try: _nd = int(_nd) if _nd is not None else None
            except (TypeError, ValueError): _nd = None
            _cur = int(item.get("dayOffset", 0))
            _moving = _nd is not None and 0 <= _nd and _nd != _cur
            if not sets and not _moving:
                return _resp(400, {"error": "nothing to update"})
            sets.append("templateEdited = :te"); vals[":te"] = True
            if _moving:
                _new = dict(item)
                _new["dayOffset"] = _nd
                if ":r" in vals: _new["rawText"] = vals[":r"]
                if ":p" in vals: _new["prescriptions"] = vals[":p"]
                if ":st" in vals: _new["sessionType"] = vals[":st"]
                if ":t" in vals: _new["title"] = vals[":t"]
                _new["templateEdited"] = True
                _sfx = psk.split("#", 2)[2] if psk.count("#") >= 2 else psk
                _nsk = f"SESSION#{_nd:04d}#{_sfx}"
                _new["SK"] = _nsk
                TABLE.put_item(Item=_new)
                TABLE.delete_item(Key={"PK": f"PLAN#{pid}", "SK": psk})
                return _resp(200, {"ok": True, "newSessionSK": _nsk,
                    "sessionType": _new.get("sessionType")})
            TABLE.update_item(Key={"PK": f"PLAN#{pid}", "SK": psk},
                UpdateExpression="SET " + ", ".join(sets),
                ExpressionAttributeValues=vals)
            return _resp(200, {"ok": True, "sessionType": vals.get(":st") or item.get("sessionType"),
                "prescriptions": len(vals.get(":p") or []) if ":p" in vals else None})
        if rk == "GET /coach/plans/detail":  # v50-plan-detail
            q = event.get("queryStringParameters") or {}
            pid = q.get("planId")
            if not pid: return _resp(400, {"error": "planId required"})
            r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"PLAN#{pid}") &
                            Key("SK").begins_with("SESSION"))
            ss = sorted(r.get("Items", []), key=lambda s: int(s.get("dayOffset", 0)))
            meta = TABLE.get_item(Key={"PK": f"PLAN#{pid}", "SK": "META"}).get("Item") or {}
            return _resp(200, {"plan": meta, "sessions": ss, "count": len(ss)})
        if rk == "POST /coach/plans/upload":
            b = _body(event)
            out, err = write_plan(b["title"], b.get("category", "run"),
                                  b.get("author", "Greg's Endurance Training"),
                                  b.get("publish", False), b["csvText"])
            return _resp(400, {"error": err}) if err else _resp(200, out)
        if rk == "POST /coach/athletes/create":
            b = _body(event)
            username = b["username"].strip().lower()
            name = b.get("name", username)
            # v45-coach-email: coach-created athletes get a recoverable account
            _cc_email = (b.get("email") or "").strip()
            _cc_attrs = [{"Name": "preferred_username", "Value": name}] if name else []
            if _cc_email:
                _cc_attrs += [{"Name": "email", "Value": _cc_email},
                              {"Name": "email_verified", "Value": "true"}]
            try:
                u = IDP.admin_create_user(UserPoolId=POOL_ID, Username=username,
                    MessageAction="SUPPRESS",
                    UserAttributes=_cc_attrs)  # v45-coach-email
                asub = next(a["Value"] for a in u["User"]["Attributes"] if a["Name"] == "sub")
            except IDP.exceptions.UsernameExistsException:
                g = IDP.admin_get_user(UserPoolId=POOL_ID, Username=username)
                asub = next(a["Value"] for a in g["UserAttributes"] if a["Name"] == "sub")
                if _cc_email:  # v45-coach-email exists-path
                    try:
                        IDP.admin_update_user_attributes(UserPoolId=POOL_ID, Username=username,
                            UserAttributes=[{"Name": "email", "Value": _cc_email},
                                            {"Name": "email_verified", "Value": "true"}])
                    except Exception as e:
                        print(f"v45 exists-path email update failed: {e}")
            # void older unredeemed invites for this athlete - one live key per door
            old_inv = TABLE.scan(FilterExpression="itemType = :t AND username = :u AND #us = :f",
                ExpressionAttributeNames={"#us": "used"},
                ExpressionAttributeValues={":t": "INVITE", ":u": username, ":f": False})
            for oi in old_inv.get("Items", []):
                TABLE.delete_item(Key={"PK": oi["PK"], "SK": "META"})
            code = "".join(random.choices("ABCDEFGHJKMNPQRSTUVWXYZ23456789", k=8))
            TABLE.put_item(Item={"PK": f"INVITE#{code}", "SK": "META", "itemType": "INVITE",
                "username": username, "athleteSub": asub, "coachSub": sub, "used": False,
                "createdAt": datetime.datetime.now(datetime.timezone.utc).isoformat()})
            TABLE.update_item(Key={"PK": f"USER#{asub}", "SK": "PROFILE"},
                UpdateExpression="SET itemType = :it, #n = if_not_exists(#n, :n), username = :u, GSI1PK = :g1, GSI1SK = :g2",
                ExpressionAttributeNames={"#n": "name"},
                ExpressionAttributeValues={":it": "PROFILE", ":n": name, ":u": username,
                    ":g1": f"COACH#{sub}", ":g2": f"ATHLETE#{asub}#PROFILE"})
            return _resp(200, {"athleteSub": asub, "username": username, "inviteCode": code})

        return _resp(404, {"error": f"no route: {rk}"})
    except KeyError as e:
        return _resp(400, {"error": f"missing field: {e}"})
    except Exception as e:
        print(f"ERROR: {e}")
        return _resp(500, {"error": "internal error"})
