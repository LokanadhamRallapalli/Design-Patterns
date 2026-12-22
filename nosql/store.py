"""Core patterns on a document database (MongoDB, pymongo)."""
from pymongo import MongoClient, ReturnDocument, WriteConcern
from pymongo.errors import DuplicateKeyError
from pymongo.read_concern import ReadConcern


def connect(uri):
    db = MongoClient(uri).get_database(
        "claims",
        write_concern=WriteConcern("majority", wtimeout=5000),
        read_concern=ReadConcern("majority"))
    db.claims.create_index([("pending.at", 1)], sparse=True)
    db.commands.create_index([("status", 1), ("started_at", 1)])
    db.runs.create_index("expires_at", expireAfterSeconds=0)
    return db


def file_claim(db, claim_id, amount_cents, event):
    """The claim and its event are one document, so they are saved together."""
    db.claims.insert_one({
        "_id": claim_id, "state": "filed", "amount_cents": amount_cents,
        "version": 1, "handled": [], "pending": [event]})


def handle_event(db, claim_id, event_id, expected, new_state, new_event):
    """Inbox check, state change and new event in one atomic update."""
    result = db.claims.update_one(
        {"_id": claim_id, "state": expected, "handled": {"$ne": event_id}},
        {"$set": {"state": new_state},
         "$inc": {"version": 1},
         "$push": {"handled": {"$each": [event_id], "$slice": -50},
                   "pending": new_event}})
    if result.modified_count == 1:
        return "handled"
    claim = db.claims.find_one({"_id": claim_id}, {"handled": 1})
    if claim and event_id in claim["handled"]:
        return "duplicate"
    return "not allowed"                          # wrong state, or no such claim


def relay_once(db, publish, limit=100):
    """Publish waiting events, oldest claim first, then remove them."""
    sent = 0
    waiting = db.claims.find({"pending.at": {"$exists": True}}, {"pending": 1})
    for claim in waiting.sort("pending.at", 1).limit(limit):
        for event in claim["pending"]:            # array order is event order
            publish(claim["_id"], event)
            db.claims.update_one({"_id": claim["_id"]},
                                 {"$pull": {"pending": {"id": event["id"]}}})
            sent += 1
    return sent


def execute(db, key, tool, args, call, crash=lambda point: None):
    """Reserve, act, record. The key is the document's _id."""
    try:                                          # one write: reserve and timestamp
        db.commands.update_one(
            {"_id": key, "status": {"$exists": False}},
            [{"$set": {"tool": tool, "args": {"$literal": args},
                       "status": "started", "started_at": "$$NOW"}}], upsert=True)
    except DuplicateKeyError:
        old = db.commands.find_one({"_id": key})
        return old["status"], old.get("result")   # "started": ask the provider
    crash("before call")
    try:
        status, result = "succeeded", call(key, args)
    except TimeoutError:
        status, result = "unknown", None          # it may have happened
    except ValueError as refused:
        status, result = "failed", {"reason": str(refused)}
    crash("after call")
    db.commands.update_one({"_id": key}, [{"$set": {
        "status": status, "result": {"$literal": result}, "finished_at": "$$NOW"}}])
    return status, result


def settle(db, lookup, older_than_ms=300_000):
    """Resolve commands whose outcome is not known, by asking the provider."""
    old = {"$expr": {"$lt": ["$started_at", {"$subtract": ["$$NOW", older_than_ms]}]}}
    for cmd in db.commands.find({"status": {"$in": ["started", "unknown"]}, **old}):
        found = lookup(cmd["_id"])
        db.commands.update_one(
            {"_id": cmd["_id"], "status": cmd["status"]},
            {"$set": {"status": "succeeded" if found else "failed", "result": found}})


def acquire(db, name, owner, ttl_ms):
    """Lease with a fencing token. All times come from the database."""
    until = {"$add": ["$$NOW", ttl_ms]}
    try:                                          # first use of this lease
        db.leases.update_one(
            {"_id": name, "token": {"$exists": False}},
            [{"$set": {"owner": owner, "token": 1, "expires_at": until}}], upsert=True)
        return 1
    except DuplicateKeyError:
        pass
    mine, expired = {"$eq": ["$owner", owner]}, {"$lte": ["$expires_at", "$$NOW"]}
    lease = db.leases.find_one_and_update(
        {"_id": name, "$expr": {"$or": [mine, expired]}},
        [{"$set": {"token": {"$cond": [expired, {"$add": ["$token", 1]}, "$token"]},
                   "owner": owner, "expires_at": until}}],
        return_document=ReturnDocument.AFTER)
    return lease["token"] if lease else None      # None: someone else holds it


def append_event(db, claim_id, expected_version, event):
    """Event store: the unique _id makes competing writers collide."""
    try:
        db.events.insert_one({"_id": {"claim": claim_id, "v": expected_version + 1},
                              **event})
        return True
    except DuplicateKeyError:
        return False


def save_step(db, run_id, step, spec_version, state, next_request, expires_at):
    """Checkpoint: a late worker cannot overwrite newer progress."""
    try:
        return db.runs.update_one(
            {"_id": run_id, "step": {"$lt": step}},
            {"$set": {"step": step, "spec_version": spec_version, "state": state,
                      "next_request": next_request, "expires_at": expires_at}},
            upsert=True).acknowledged
    except DuplicateKeyError:
        return False


def differences(db, minutes=15):
    """Compare our payments with the provider's statement."""
    cutoff = {"$subtract": ["$$NOW", minutes * 60_000]}
    return list(db.commands.aggregate([
        {"$match": {"tool": "pay", "status": "succeeded",
                    "$expr": {"$lt": ["$started_at", cutoff]}}},
        {"$project": {"key": "$_id", "ours": "$args.amount_cents"}},
        {"$unionWith": {"coll": "statement", "pipeline": [
            {"$match": {"$expr": {"$lt": ["$at", cutoff]}}},
            {"$project": {"key": 1, "theirs": "$amount_cents"}}]}},
        {"$group": {"_id": "$key", "ours": {"$push": "$ours"},
                    "theirs": {"$push": "$theirs"}}},
        {"$set": {"problem": {"$switch": {"branches": [
            {"case": {"$eq": [{"$size": "$theirs"}, 0]}, "then": "missing there"},
            {"case": {"$eq": [{"$size": "$ours"}, 0]}, "then": "missing here"},
            {"case": {"$gt": [{"$size": "$theirs"}, 1]}, "then": "duplicate"},
            {"case": {"$ne": ["$ours", "$theirs"]}, "then": "amounts differ"}],
            "default": None}}}},
        {"$match": {"problem": {"$ne": None}}},
        {"$sort": {"_id": 1}}]))
