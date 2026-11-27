"""MongoDB backend: the raw lines are inserted untouched; all parsing and aggregation run inside
MongoDB as aggregation pipelines ($regexFind, $group, $merge, $out)."""
from pymongo import MongoClient

from .. import config, spec
from .base import Backend

INSERT_CHUNK = 50_000      # driver-level write chunking only; unrelated to the logical batch size


def cap(i):
    return {"$arrayElemAt": ["$m.captures", i]}


def parse_pipeline():
    """raw_batch documents {_id, batch_id, line} -> structured documents merged into parsed_logs."""
    month = {"$arrayElemAt": [[f"{i:02d}" for i in range(1, 13)],
                              {"$indexOfArray": [spec.MONTHS, cap(4)]}]}
    log_date = {"$concat": [cap(5), "-", month, "-", cap(3)]}
    return [
        {"$set": {"m": {"$regexFind": {"input": "$line", "regex": spec.LINE_RE_ANCHORED}}}},
        {"$match": {"m": {"$ne": None}}},
        {"$set": {"r": {"$regexFind": {"input": cap(10), "regex": spec.REQ_RE_ANCHORED}}}},
        {"$project": {
            "_id": 1,
            "batch_id": 1,
            "host": cap(0),
            "timestamp": {"$concat": [log_date, " ", cap(6), ":", cap(7), ":", cap(8)]},
            "log_date": log_date,
            "log_hour": {"$toInt": cap(6)},
            "http_method": {"$cond": [{"$eq": ["$r", None]}, None, {"$arrayElemAt": ["$r.captures", 0]}]},
            "resource_path": {"$cond": [{"$eq": ["$r", None]}, cap(10),
                                        {"$arrayElemAt": ["$r.captures", 1]}]},
            "protocol_version": {"$cond": [{"$eq": ["$r", None]}, None,
                                           {"$arrayElemAt": ["$r.captures", 2]}]},
            "status_code": {"$toInt": cap(11)},
            "bytes_transferred": {"$cond": [{"$in": [cap(12), [None, "-"]]}, {"$toLong": 0},
                                            {"$toLong": cap(12)}]},
        }},
        {"$merge": {"into": "parsed_logs", "on": "_id", "whenMatched": "fail",
                    "whenNotMatched": "insert"}},
    ]


def malformed_pipeline():
    """Malformed records are kept in their own collection (and counted), never dropped silently."""
    return [
        {"$set": {"m": {"$regexFind": {"input": "$line", "regex": spec.LINE_RE_ANCHORED}}}},
        {"$match": {"m": None}},
        {"$project": {"_id": 1, "batch_id": 1, "line": 1}},
        {"$merge": {"into": "malformed_logs", "on": "_id", "whenMatched": "fail",
                    "whenNotMatched": "insert"}},
    ]


def is_error():
    return {"$cond": [{"$and": [{"$gte": ["$status_code", spec.ERROR_MIN]},
                                {"$lte": ["$status_code", spec.ERROR_MAX]}]}, 1, 0]}


QUERY_PIPELINES = {
    # Q1 Daily Traffic Summary
    "q1": [
        {"$group": {"_id": {"d": "$log_date", "s": "$status_code"},
                    "request_count": {"$sum": 1}, "total_bytes": {"$sum": "$bytes_transferred"}}},
        {"$project": {"_id": 0, "log_date": "$_id.d", "status_code": "$_id.s",
                      "request_count": 1, "total_bytes": 1}},
        {"$out": "q1_result"},
    ],
    # Q2 Top Requested Resources
    "q2": [
        # level 1: one document per (resource_path, host)
        {"$group": {"_id": {"p": "$resource_path", "h": "$host"},
                    "c": {"$sum": 1}, "b": {"$sum": "$bytes_transferred"}}},
        # level 2: one document per resource_path; level-1 documents = distinct hosts
        {"$group": {"_id": "$_id.p", "request_count": {"$sum": "$c"}, "total_bytes": {"$sum": "$b"},
                    "distinct_host_count": {"$sum": 1}}},
        {"$sort": {"request_count": -1, "_id": 1}},
        {"$limit": spec.TOP_N},
        {"$project": {"_id": 0, "resource_path": "$_id", "request_count": 1, "total_bytes": 1,
                      "distinct_host_count": 1}},
        {"$out": "q2_result"},
    ],
    # Q3 Hourly Error Analysis
    "q3": [
        # level 1: one document per (log_date, log_hour, host)
        {"$group": {"_id": {"d": "$log_date", "h": "$log_hour", "host": "$host"},
                    "total": {"$sum": 1}, "errors": {"$sum": is_error()}}},
        # level 2: one document per (log_date, log_hour); hours without errors are kept
        {"$group": {"_id": {"d": "$_id.d", "h": "$_id.h"},
                    "error_request_count": {"$sum": "$errors"},
                    "total_request_count": {"$sum": "$total"},
                    "distinct_error_hosts": {"$sum": {"$cond": [{"$gt": ["$errors", 0]}, 1, 0]}}}},
        # error_rate rounded half-up to 6 decimals with integer arithmetic (identical in every pipeline)
        {"$project": {"_id": 0, "log_date": "$_id.d", "log_hour": "$_id.h",
                      "error_request_count": 1, "total_request_count": 1, "distinct_error_hosts": 1,
                      "error_rate": {"$divide": [
                          {"$floor": {"$divide": [
                              {"$add": [{"$multiply": [2000000, "$error_request_count"]},
                                        "$total_request_count"]},
                              {"$multiply": [2, "$total_request_count"]}]}},
                          1000000]}}},
        {"$out": "q3_result"},
    ],
}


class MongoBackend(Backend):
    name = "mongodb"

    def __init__(self, run_id, log_path, snapshot=None):
        super().__init__(run_id, log_path, snapshot)
        self.client = MongoClient(config.MONGO_URI)
        self.dbname = f"logetl_snap_{snapshot}" if snapshot else f"logetl_run_{run_id}"
        self.db = self.client[self.dbname]
        self.seq = 0

    def prepare(self):
        self.client.drop_database(self.dbname)
        self.db["parsed_logs"].create_index("batch_id")
        self.db["malformed_logs"].create_index("batch_id")

    def open_snapshot(self):
        self.warm = True
        if self.db["_snapshot"].count_documents({"complete": True}) != 1:
            raise RuntimeError(f"mongodb: snapshot {self.snapshot} has no completion marker")

    def process_batch(self, batch) -> int:
        raw = self.db["raw_batch"]
        raw.drop()
        docs = []
        with self.stage("transfer"):
            for path in batch.paths:
                with open(path, "rb") as f:
                    for line in f:
                        self.seq += 1
                        # only the LF terminator is removed; BSON strings are UTF-8, so a byte
                        # sequence that is not valid UTF-8 becomes U+FFFD (same rule in every engine)
                        if line.endswith(b"\n"):
                            line = line[:-1]
                        docs.append({"_id": self.seq, "batch_id": batch.batch_id,
                                     "line": line.decode("utf-8", errors="replace")})
                        if len(docs) == INSERT_CHUNK:
                            raw.insert_many(docs, ordered=False)
                            docs = []
            if docs:
                raw.insert_many(docs, ordered=False)
        seen = raw.estimated_document_count()
        if seen != batch.records:
            raise RuntimeError("mongodb: inserted document count differs from the batch size")
        with self.stage("parse"):
            raw.aggregate(parse_pipeline(), allowDiskUse=True)
            raw.aggregate(malformed_pipeline(), allowDiskUse=True)
        self.parser_invocations += seen
        malformed = self.db["malformed_logs"].count_documents({"batch_id": batch.batch_id})
        parsed = self.db["parsed_logs"].count_documents({"batch_id": batch.batch_id})
        if parsed + malformed != batch.records:
            raise RuntimeError("mongodb: parsed + malformed differs from the batch size")
        raw.drop()
        return malformed

    def run_query(self, query, batch_id=None):
        pipeline = QUERY_PIPELINES[query]
        if batch_id is not None:
            pipeline = [{"$match": {"batch_id": batch_id}}] + pipeline
        self.db["parsed_logs"].aggregate(pipeline, allowDiskUse=True)
        cols = spec.QUERIES[query][1]
        return [[str(d[c]) for c in cols] for d in self.db[f"{query}_result"].find({}, {"_id": 0})]

    def dump_parsed(self):
        cols = ["host", "timestamp", "log_date", "log_hour", "http_method", "resource_path",
                "protocol_version", "status_code", "bytes_transferred"]
        return [tuple(d[c] for c in cols) for d in self.db["parsed_logs"].find({}).sort("_id", 1)]

    def base_location(self):
        return self.dbname

    def publish_snapshot(self):
        self.db["_snapshot"].insert_one({"_id": 1, "complete": True})
        self._drop_results()
        self.published = True

    def _drop_results(self):
        for q in spec.QUERIES:
            self.db[f"{q}_result"].drop()

    def delete_snapshot(self):
        self.client.drop_database(self.dbname)

    def cleanup(self):
        if not self.snapshot:
            self.client.drop_database(self.dbname)
        elif self.warm:
            self._drop_results()
        elif not self.published:
            self.delete_snapshot()
