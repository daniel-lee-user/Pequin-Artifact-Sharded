#ifndef _PEQUIN_SERVER_QUERY_UTILS_
#define _PEQUIN_SERVER_QUERY_UTILS_

#pragma once

#include <algorithm>
#include <cctype>
#include <unordered_map>
#include <unordered_set>
#include <set>
#include <sstream>
#include <string>
#include <vector>
#include <time.h>
#include <cstdint>

#include "store/common/common-proto.pb.h"
#include "store/pequinstore/pequin-proto.pb.h"
#include "store/common/query_result/query-result-proto.pb.h"
#include "store/pequinstore/pequin-proto.pb.h"
#include "store/pequinstore/query-proto.pb.h"
#include "store/common/query_result/query_result_proto_builder.h"
#include "store/common/transaction.h"
#include "store/pequinstore/common.h"
#include "lib/message.h"

namespace pequinstore {

uint64_t NowMonotonicMicros();
std::string TruncateSqlForWarning(const std::string &sql, size_t max_len = 512);
std::string ToLowerCopy(const std::string &s);
bool ContainsCaseInsensitive(const std::string &haystack, const std::string &needle);
std::string StripQualifier(std::string ident);
bool IsNumericLiteral(const std::string &v);
std::string EscapeSqlLiteral(const std::string &in);
bool IsLikelyFullTableScanFragment(const std::string &fragment_sql);
void CollectColumnValuesFromPayload(const std::string &payload, const std::vector<std::string> &column_candidates, std::set<std::string> *out_values);
// Extract per-row values for a set of columns from a serialized payload.
// per_col_candidates[c] is the candidate name list (e.g. {"i_id","item.i_id"}) for column c.
// On success, out_rows[r][c] holds the value of column c in row r (empty string if the
// field is empty). Returns false (and leaves out_rows untouched) if the payload cannot be
// parsed or any requested column is absent — signalling the caller to fall back.
bool ExtractPerRowColumnValues(const std::string &payload,
                               const std::vector<std::vector<std::string>> &per_col_candidates,
                               std::vector<std::vector<std::string>> *out_rows);
std::string TruncateValueForWarning(const std::string &value, size_t max_len = 64);
std::string SummarizePayloadForWarning(const std::string &payload, size_t max_rows, size_t max_cols);
int64_t GetPayloadRowCount(const std::string &payload);
std::string TrimCopy(const std::string &s);
std::vector<std::string> SplitTopLevelCsv(const std::string &in);
std::string DeriveOutputNameFromSelectExpr(const std::string &expr);
bool IsLikelyJoinSql(const std::string &query_text);
void CanonicalizeReadSet(proto::ReadSet *read_set);
void AppendReadSet(proto::ReadSet *dst, const proto::ReadSet &src);
bool ReplicaListContainsReplica(const proto::ReplicaList &replica_list, uint64_t replica_id);
std::string BuildShortCircuitJoinPayload(const std::string &query_text);

template <typename SetLike>
std::string FormatUint64Set(const SetLike &values) {
    std::ostringstream ss;
    ss << "{";
    bool first = true;
    for (const auto &v : values) {
        if (!first) ss << ",";
        ss << v;
        first = false;
    }
    ss << "}";
    return ss.str();
}

template <typename MapLike>
std::string FormatUint64MapKeys(const MapLike &values) {
    std::ostringstream ss;
    ss << "{";
    bool first = true;
    for (const auto &entry : values) {
        if (!first) ss << ",";
        ss << entry.first;
        first = false;
    }
    ss << "}";
    return ss.str();
}

}

#endif
