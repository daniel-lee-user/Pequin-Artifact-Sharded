#include "querysync-utils.h"

// constexpr uint64_t kSlowQueryThresholdUs = 5000;
namespace pequinstore {

uint64_t NowMonotonicMicros() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000 * 1000 +
           static_cast<uint64_t>(ts.tv_nsec / 1000);
}

std::string TruncateSqlForWarning(const std::string &sql, size_t max_len) {
    if (sql.size() <= max_len) {
        return sql;
    }
    return sql.substr(0, max_len) + " ...";
}

std::string ToLowerCopy(const std::string &s) {
    std::string out = s;
    std::transform(out.begin(), out.end(), out.begin(), [](unsigned char c) {
        return static_cast<char>(std::tolower(c));
    });
    return out;
}

bool ContainsCaseInsensitive(const std::string &haystack, const std::string &needle) {
    if (needle.empty()) return true;
    return ToLowerCopy(haystack).find(ToLowerCopy(needle)) != std::string::npos;
}

std::string StripQualifier(std::string ident) {
    size_t dot = ident.rfind('.');
    if (dot != std::string::npos && dot + 1 < ident.size()) {
        ident = ident.substr(dot + 1);
    }
    return ident;
}

bool IsNumericLiteral(const std::string &v) {
    if (v.empty()) return false;
    size_t start = (v[0] == '-') ? 1 : 0;
    if (start >= v.size()) return false;
    if(v[0] == '0' && v.size() > 1) return false; // if value starts with 0 it must be a string
    for (size_t i = start; i < v.size(); ++i) {
        if (!std::isdigit(static_cast<unsigned char>(v[i]))) {
            return false;
        }
    }
    return true;
}

std::string EscapeSqlLiteral(const std::string &in) {
    std::string out;
    out.reserve(in.size() + 8);
    for (char c : in) {
        if (c == '\'') out += "''";
        else out.push_back(c);
    }
    return out;
}

bool IsLikelyFullTableScanFragment(const std::string &fragment_sql) {
    return !ContainsCaseInsensitive(fragment_sql, " where ");
}

int FindColumnIndex(const SQLResult &result, const std::vector<std::string> &candidates) {
    for (int i = 0; i < result.column_names_size(); ++i) {
        const std::string col = ToLowerCopy(result.column_names(i));
        for (const auto &cand : candidates) {
            if (col == ToLowerCopy(cand)) {
                return i;
            }
        }
    }
    return -1;
}

void CollectColumnValuesFromPayload(const std::string &payload,
                                    const std::vector<std::string> &column_candidates,
                                    std::set<std::string> *out_values) {
    if (out_values == nullptr || payload.empty()) {
        return;
    }

    SQLResult parsed;
    if (!parsed.ParseFromString(payload)) {
        return;
    }

    const int idx = FindColumnIndex(parsed, column_candidates);
    if (idx < 0) {
        return;
    }

    for (const auto &row : parsed.rows()) {
        if (idx < row.fields_size()) {
            const std::string &v = row.fields(idx).data();
            if (!v.empty()) {
                out_values->insert(v);
            }
        }
    }
}

bool ExtractPerRowColumnValues(const std::string &payload,
                               const std::vector<std::vector<std::string>> &per_col_candidates,
                               std::vector<std::vector<std::string>> *out_rows) {
    if (out_rows == nullptr || payload.empty()) {
        return false;
    }

    SQLResult parsed;
    if (!parsed.ParseFromString(payload)) {
        return false;
    }

    // Resolve each requested column to a payload column index; bail if any is missing.
    std::vector<int> col_idx(per_col_candidates.size(), -1);
    for (size_t c = 0; c < per_col_candidates.size(); ++c) {
        col_idx[c] = FindColumnIndex(parsed, per_col_candidates[c]);
        if (col_idx[c] < 0) {
            return false;
        }
    }

    out_rows->clear();
    out_rows->reserve(parsed.rows_size());
    for (const auto &row : parsed.rows()) {
        std::vector<std::string> vals(per_col_candidates.size());
        for (size_t c = 0; c < per_col_candidates.size(); ++c) {
            const int idx = col_idx[c];
            if (idx < row.fields_size()) {
                vals[c] = row.fields(idx).data();
            }
        }
        out_rows->push_back(std::move(vals));
    }
    return true;
}

std::string TruncateValueForWarning(const std::string &value, size_t max_len) {
    if (value.size() <= max_len) {
        return value;
    }
    return value.substr(0, max_len) + "...";
}

std::string SummarizePayloadForWarning(const std::string &payload,
                                       size_t max_rows,
                                       size_t max_cols) {
    SQLResult parsed;
    if (!parsed.ParseFromString(payload)) {
        return "parse=failed";
    }

    std::ostringstream ss;
    ss << "parse=ok rows=" << parsed.rows_size()
       << " cols=" << parsed.column_names_size();

    const size_t row_limit = std::min(max_rows, static_cast<size_t>(parsed.rows_size()));
    for (size_t r = 0; r < row_limit; ++r) {
        const auto &row = parsed.rows(static_cast<int>(r));
        ss << " sample_row" << r << "={";
        const size_t col_limit = std::min(max_cols, static_cast<size_t>(row.fields_size()));
        for (size_t c = 0; c < col_limit; ++c) {
            if (c > 0) ss << ",";
            const std::string col_name = (c < static_cast<size_t>(parsed.column_names_size()))
                ? parsed.column_names(static_cast<int>(c))
                : ("col" + std::to_string(c));
            ss << col_name << "=" << TruncateValueForWarning(row.fields(static_cast<int>(c)).data());
        }
        if (static_cast<size_t>(row.fields_size()) > col_limit) {
            ss << ",...";
        }
        ss << "}\n";
    }
    return ss.str();
}

int64_t GetPayloadRowCount(const std::string &payload) {
    SQLResult parsed;
    if (!parsed.ParseFromString(payload)) {
        return -1;
    }
    return parsed.rows_size();
}

std::string TrimCopy(const std::string &s) {
    size_t start = 0;
    while (start < s.size() && std::isspace(static_cast<unsigned char>(s[start]))) {
        ++start;
    }
    size_t end = s.size();
    while (end > start && std::isspace(static_cast<unsigned char>(s[end - 1]))) {
        --end;
    }
    return s.substr(start, end - start);
}

std::vector<std::string> SplitTopLevelCsv(const std::string &in) {
    std::vector<std::string> out;
    std::string cur;
    int paren_depth = 0;
    bool in_single_quote = false;

    for (size_t i = 0; i < in.size(); ++i) {
        const char c = in[i];
        if (c == '\'' && (i == 0 || in[i - 1] != '\\')) {
            in_single_quote = !in_single_quote;
            cur.push_back(c);
            continue;
        }
        if (!in_single_quote) {
            if (c == '(') {
                ++paren_depth;
            } else if (c == ')' && paren_depth > 0) {
                --paren_depth;
            } else if (c == ',' && paren_depth == 0) {
                out.push_back(TrimCopy(cur));
                cur.clear();
                continue;
            }
        }
        cur.push_back(c);
    }
    if (!cur.empty()) {
        out.push_back(TrimCopy(cur));
    }
    return out;
}

std::string DeriveOutputNameFromSelectExpr(const std::string &expr) {
    const std::string trimmed = TrimCopy(expr);
    if (trimmed.empty()) {
        return "col";
    }

    const std::string lowered = ToLowerCopy(trimmed);
    const size_t as_pos = lowered.rfind(" as ");
    if (as_pos != std::string::npos && as_pos + 4 < trimmed.size()) {
        return TrimCopy(trimmed.substr(as_pos + 4));
    }

    const std::string stripped = StripQualifier(trimmed);
    if (!stripped.empty()) {
        return stripped;
    }
    return trimmed;
}

bool IsLikelyJoinSql(const std::string &query_text) {
    const std::string lowered = ToLowerCopy(query_text);
    const size_t from_pos = lowered.find(" from ");
    if (from_pos == std::string::npos) {
        return false;
    }
    size_t from_end = lowered.find(" where ", from_pos + 6);
    if (from_end == std::string::npos) {
        from_end = lowered.find(" group by ", from_pos + 6);
    }
    if (from_end == std::string::npos) {
        from_end = lowered.find(" order by ", from_pos + 6);
    }
    if (from_end == std::string::npos) {
        from_end = lowered.find(" limit ", from_pos + 6);
    }
    if (from_end == std::string::npos) {
        from_end = lowered.size();
    }
    const std::string from_clause = lowered.substr(from_pos + 6, from_end - (from_pos + 6));
    return from_clause.find(" join ") != std::string::npos ||
           from_clause.find(',') != std::string::npos;
}
void CanonicalizeReadSet(proto::ReadSet *read_set) {
    if (read_set == nullptr) {
        return;
    }

    try {
        std::sort(read_set->mutable_read_set()->begin(),
                  read_set->mutable_read_set()->end(),
                  sortReadSetByKey);
        read_set->mutable_read_set()->erase(
            std::unique(read_set->mutable_read_set()->begin(),
                        read_set->mutable_read_set()->end(),
                        equalReadMsg),
            read_set->mutable_read_set()->end());
    } catch (...) {
        Panic("Coordinator received a fragment read set with conflicting row versions");
    }

    try {
        std::sort(read_set->mutable_deps()->begin(),
                  read_set->mutable_deps()->end(),
                  sortDepSet);
        read_set->mutable_deps()->erase(
            std::unique(read_set->mutable_deps()->begin(),
                        read_set->mutable_deps()->end(),
                        equalDep),
            read_set->mutable_deps()->end());
    } catch (...) {
        Panic("Coordinator received a fragment read set with conflicting deps");
    }

    auto *predicates = read_set->mutable_read_predicates();
    std::sort(predicates->begin(), predicates->end(), [](const proto::ReadPredicate &lhs, const proto::ReadPredicate &rhs) {
        return lhs.SerializeAsString() < rhs.SerializeAsString();
    });
    predicates->erase(std::unique(predicates->begin(), predicates->end(), [](const proto::ReadPredicate &lhs, const proto::ReadPredicate &rhs) {
        return lhs.SerializeAsString() == rhs.SerializeAsString();
    }), predicates->end());
}

void AppendReadSet(proto::ReadSet *dst, const proto::ReadSet &src) {
    if (dst == nullptr) {
        return;
    }
    for (const auto &read : src.read_set()) {
        *dst->add_read_set() = read;
    }
    for (const auto &dep : src.deps()) {
        *dst->add_deps() = dep;
    }
    for (const auto &pred : src.read_predicates()) {
        *dst->add_read_predicates() = pred;
    }
}

bool ReplicaListContainsReplica(const proto::ReplicaList &replica_list, uint64_t replica_id) {
    for (const auto id_val : replica_list.replicas()) {
        if (id_val == replica_id) {
            return true;
        }
    }
    return false;
}

std::string BuildShortCircuitJoinPayload(const std::string &query_text) {
    SQLResult out;
    const std::string lowered = ToLowerCopy(query_text);
    const size_t select_pos = lowered.find("select ");
    const size_t from_pos = lowered.find(" from ");

    std::vector<std::string> select_exprs;
    if (select_pos != std::string::npos && from_pos != std::string::npos && from_pos > select_pos + 7) {
        const std::string select_part = query_text.substr(select_pos + 7, from_pos - (select_pos + 7));
        select_exprs = SplitTopLevelCsv(select_part);
    }

    if (select_exprs.empty()) {
        out.add_column_names("empty_result");
        return out.SerializeAsString();
    }

    for (const auto &expr : select_exprs) {
        out.add_column_names(DeriveOutputNameFromSelectExpr(expr));
    }

    const bool has_group_by = lowered.find(" group by ") != std::string::npos;
    bool has_count_agg = false;
    for (const auto &expr : select_exprs) {
        if (ContainsCaseInsensitive(expr, "count(")) {
            has_count_agg = true;
            break;
        }
    }

    // For COUNT aggregates without GROUP BY, return a single row with count=0.
    if (has_count_agg && !has_group_by) {
        RowProto *row = out.add_rows();
        for (const auto &expr : select_exprs) {
            FieldProto *field = row->add_fields();
            if (ContainsCaseInsensitive(expr, "count(")) {
                field->set_data("0");
            } else {
                field->set_data("varlen_null");
            }
        }
    }

    return out.SerializeAsString();
}

} // namespace pequinstore
