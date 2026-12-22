"""What survives when the primary dies? Weak and majority writes compared.

Both secondaries are down when one command is written with each setting. Then the
primary is lost, and the two secondaries return and carry on without it.
"""
import os, signal, subprocess, sys, time
from pymongo import MongoClient, WriteConcern
from pymongo.errors import PyMongoError

PORTS = (27101, 27102, 27103)
URI = "mongodb://" + ",".join(f"127.0.0.1:{p}" for p in PORTS) + "/?replicaSet=rs"
pid = lambda p: int(open(f"/tmp/rs/{p}.pid").read())


def start(p):
    subprocess.run([sys.argv[1], "--replSet", "rs", "--port", str(p), "--bind_ip",
                    "127.0.0.1", "--dbpath", f"/tmp/rs/{p}", "--logpath",
                    f"/tmp/rs/{p}.log", "--fork", "--wiredTigerCacheSizeGB", "0.25",
                    "--pidfilepath", f"/tmp/rs/{p}.pid"], stdout=subprocess.DEVNULL)


def trial(n):
    client = MongoClient(URI, serverSelectionTimeoutMS=30_000)
    client.admin.command("ping"); primary = None
    while not primary: primary = client.primary; time.sleep(.2)
    others = [p for p in PORTS if p != primary[1]]
    for p in others: os.kill(pid(p), signal.SIGKILL)
    direct = MongoClient(f"mongodb://127.0.0.1:{primary[1]}/?directConnection=true", retryWrites=False).lab
    told = {}
    for name, wc in (("w1", WriteConcern(1)), ("majority", WriteConcern("majority", wtimeout=500))):
        try:
            direct.get_collection("commands", write_concern=wc).insert_one({"_id": f"{name}-{n}"}); told[name] = "saved"
        except PyMongoError as e: told[name] = "not confirmed"
    os.kill(pid(primary[1]), signal.SIGKILL)
    for p in others: start(p)
    left = MongoClient("mongodb://" + ",".join(f"127.0.0.1:{p}" for p in others) + "/?replicaSet=rs", serverSelectionTimeoutMS=30_000)
    commands = left.lab.get_collection("commands", write_concern=WriteConcern("majority"))
    while True:
        try: commands.insert_one({"_id": f"after-{n}"}); break
        except PyMongoError: time.sleep(.1)
    found = {k: commands.find_one({"_id": f"{k}-{n}"}) is not None for k in told}
    start(primary[1])
    time.sleep(8)
    return told, found


MongoClient(URI).drop_database("lab")
for n in range(5): print(n, *trial(n), flush=True)
