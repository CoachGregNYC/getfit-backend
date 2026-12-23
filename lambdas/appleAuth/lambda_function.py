"""getfit-appleAuth v2 (2026-12-22): Sign in with Apple via Cognito custom auth + registration API + Apple ID -> athlete linking."""
import json, time, urllib.request, os
import boto3, jwt
from jwt import PyJWKClient

POOL_ID = os.environ["POOL_ID"]
BUNDLE_ID = os.environ["BUNDLE_ID"]
IDP = boto3.client("cognito-idp")
TABLE = boto3.resource("dynamodb").Table("GetFit")
_jwks = PyJWKClient("https://appleid.apple.com/auth/keys")

def verify_apple(identity_token):
    key = _jwks.get_signing_key_from_jwt(identity_token)
    claims = jwt.decode(identity_token, key.key, algorithms=["RS256"],
                        audience=BUNDLE_ID, issuer="https://appleid.apple.com")
    return claims  # raises on any failure

def _resp(code, body):
    return {"statusCode": code, "headers": {"Content-Type": "application/json"},
            "body": json.dumps(body)}

# ---- v2 (2026-12-22): Apple ID -> athlete linking. One row: PK APPLE#<sub> SK LINK. ----
from boto3.dynamodb.conditions import Key

def _apple_username(claims):
    return "apple_" + claims["sub"].replace(".", "").replace("-", "")[:64]

def _link_get(apple_sub):
    try:
        return TABLE.get_item(Key={"PK": f"APPLE#{apple_sub}", "SK": "LINK"}).get("Item")
    except Exception as e:
        print(f"link get failed: {e}"); return None

def _link_put(apple_sub, username, cognito_sub, source):
    TABLE.put_item(Item={"PK": f"APPLE#{apple_sub}", "SK": "LINK", "itemType": "APPLELINK",
                         "appleSub": apple_sub, "username": username, "cognitoSub": cognito_sub,
                         "linkedAt": int(time.time()), "linkedFrom": source})

def _user_by_name(username):
    """(cognitoSub, attrs) or (None, None)."""
    try:
        g = IDP.admin_get_user(UserPoolId=POOL_ID, Username=username)
        sub = next(a["Value"] for a in g["UserAttributes"] if a["Name"] == "sub")
        return sub, g["UserAttributes"]
    except IDP.exceptions.UserNotFoundException:
        return None, None

def _account_has_data(cognito_sub):
    """True when the athlete has any enrollment, benchmark or scheduled session."""
    pk = Key("PK").eq(f"USER#{cognito_sub}")
    for prefix in ("ENROLLMENT#", "BENCH#", "SCHED#"):
        r = TABLE.query(KeyConditionExpression=pk & Key("SK").begins_with(prefix), Limit=1, Select="COUNT")
        if r.get("Count", 0) > 0: return True
    return False

def _delete_empty_apple_user(username):
    """Delete an apple_ user and its USER# rows, only when it has no data. Returns what happened."""
    sub, _ = _user_by_name(username)
    if not sub: return "absent"
    if _account_has_data(sub): return "has-data"
    r = TABLE.query(KeyConditionExpression=Key("PK").eq(f"USER#{sub}"))
    with TABLE.batch_writer() as bw:
        for it in r.get("Items", []):
            bw.delete_item(Key={"PK": it["PK"], "SK": it["SK"]})
    IDP.admin_delete_user(UserPoolId=POOL_ID, Username=username)
    print(f"deleted empty apple user {username} ({sub}), {len(r.get('Items', []))} rows")
    return "deleted"

def _do_link(apple_sub, target_username, source, apple_username=None):
    """Shared by the API route and the coach task. Returns (code, body)."""
    cur = _link_get(apple_sub)
    if cur and cur.get("username") != target_username:
        return 409, {"error": f"this Apple ID is already linked to {cur.get('username')}"}
    if target_username.startswith("apple_"):
        return 400, {"error": "target must be a username account, not an Apple-created one"}
    tsub, _ = _user_by_name(target_username)
    if not tsub: return 404, {"error": "target user not found"}
    _link_put(apple_sub, target_username, tsub, source)
    cleaned = _delete_empty_apple_user(apple_username or ("apple_" + apple_sub.replace(".", "").replace("-", "")[:64]))
    print(f"apple link: {apple_sub[:12]}… -> {target_username} ({tsub}) from {source}; old apple user: {cleaned}")
    return 200, {"ok": True, "username": target_username, "oldAppleAccount": cleaned}

def lambda_handler(event, context):
    ts = event.get("triggerSource", "")
    # ---- Cognito custom-auth triggers ----
    if ts == "DefineAuthChallenge_Authentication":
        s = event["request"]["session"]
        if s and s[-1].get("challengeName") == "CUSTOM_CHALLENGE" and s[-1].get("challengeResult"):
            event["response"].update(issueTokens=True, failAuthentication=False)
        elif len(s) >= 2:
            event["response"].update(issueTokens=False, failAuthentication=True)
        else:
            event["response"].update(issueTokens=False, failAuthentication=False,
                                     challengeName="CUSTOM_CHALLENGE")
        return event
    if ts == "CreateAuthChallenge_Authentication":
        event["response"].update(publicChallengeParameters={"type": "APPLE_TOKEN"},
                                 privateChallengeParameters={"type": "APPLE_TOKEN"})
        return event
    if ts == "VerifyAuthChallengeResponse_Authentication":
        try:
            claims = verify_apple(event["request"]["challengeAnswer"])
            expected = _apple_username(claims)
            ok = (event["userName"] == expected)
            if not ok:   # v2: a linked athlete signs in with Apple under their own username
                link = _link_get(claims["sub"])
                ok = bool(link and link.get("username") == event["userName"])
            event["response"]["answerCorrect"] = ok
        except Exception as e:
            print(f"apple verify failed: {e}")
            event["response"]["answerCorrect"] = False
        return event

    # ---- API: POST /auth/apple/register (public, idempotent find-or-create) ----
    if event.get("routeKey") == "POST /auth/apple/register":
        try:
            b = json.loads(event.get("body") or "{}")
            claims = verify_apple(b["identityToken"])
        except Exception as e:
            print(f"register verify failed: {e}")
            return _resp(401, {"error": "invalid Apple token"})
        username = _apple_username(claims)
        email = claims.get("email", "")
        link = _link_get(claims["sub"])                      # v2
        if link:
            lsub, _ = _user_by_name(link["username"])
            if lsub:
                if b.get("probe"):
                    return _resp(200, {"exists": True, "linked": True, "username": link["username"],
                                       "hasData": _account_has_data(lsub)})
                return _resp(200, {"username": link["username"], "created": False, "linked": True})
        if b.get("probe"):                                    # v2: answer only, create nothing
            esub, _ = _user_by_name(username)
            return _resp(200, {"exists": bool(esub), "linked": False, "username": username,
                               "hasData": _account_has_data(esub) if esub else False})
        first = (b.get("firstName") or "").strip()
        last = (b.get("lastName") or "").strip()
        display = (f"{first} {last}").strip() or "Athlete"
        created = False
        try:
            u = IDP.admin_create_user(UserPoolId=POOL_ID, Username=username,
                MessageAction="SUPPRESS",
                UserAttributes=([{"Name": "preferred_username", "Value": display}] +
                    ([{"Name": "email", "Value": email},
                      {"Name": "email_verified", "Value": "true"}] if email else [])))
            asub = next(a["Value"] for a in u["User"]["Attributes"] if a["Name"] == "sub")
            created = True
        except IDP.exceptions.UsernameExistsException:
            g = IDP.admin_get_user(UserPoolId=POOL_ID, Username=username)
            asub = next(a["Value"] for a in g["UserAttributes"] if a["Name"] == "sub")
        if created:
            item = {"PK": f"USER#{asub}", "SK": "PROFILE", "itemType": "PROFILE",
                    "name": display, "username": username, "selfSignup": True,
                    "provider": "apple"}
            if first: item["firstName"] = first
            if last: item["lastName"] = last
            if email: item["email"] = email
            TABLE.put_item(Item=item)
        return _resp(200, {"username": username, "created": created})

    # ---- v2: POST /auth/apple/link — the signed-in athlete claims this Apple ID ----
    if event.get("routeKey") == "POST /auth/apple/link":
        try:
            b = json.loads(event.get("body") or "{}")
            claims = verify_apple(b["identityToken"])
        except Exception as e:
            print(f"link verify failed: {e}")
            return _resp(401, {"error": "invalid Apple token"})
        try:
            me = IDP.get_user(AccessToken=b.get("accessToken") or "")
        except Exception as e:
            print(f"link: access token rejected: {e}")
            return _resp(401, {"error": "sign in first"})
        code, body = _do_link(claims["sub"], me["Username"], "app", _apple_username(claims))
        return _resp(code, body)

    # ---- v2: manual coach task (lambda invoke) ----
    if isinstance(event, dict) and event.get("task") == "appleLink":
        au = str(event.get("appleUsername") or ""); tu = str(event.get("targetUsername") or "")
        if not au.startswith("apple_") or not tu:
            return _resp(400, {"error": "appleUsername (apple_…) and targetUsername required"})
        asub, attrs = _user_by_name(au)
        if not asub: return _resp(404, {"error": "apple user not found"})
        # recover the Apple sub from the username (reverse of _apple_username is lossy only for
        # the dots/dashes Apple never puts in a sub; the stored username IS the lookup key)
        apple_sub = au[len("apple_"):]
        code, body = _do_link(apple_sub, tu, "coach", au)
        return _resp(code, body)

    return _resp(404, {"error": "unknown event"})
