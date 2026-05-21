/***********************************************************************
 *
 * store/pequinstore/shardquery-merge.cc: 
 *      Merges payload from other shards
 *
 * Copyright 2026 Daniel Lee <dhl93@cornell.edu>
 *            
 * Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), 
 * to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, 
 * and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
 * MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. 
 * IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, 
 * TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 *
 **********************************************************************/

#include "store/pequinstore/server.h"
#include <unordered_map>
#include <unordered_set>
#include <set>
#include <sys/time.h>
#include <sstream>
#include <list>
#include <utility>

#include "lib/assert.h"
#include "store/common/query_result/query_result_proto_builder.h"
#include "store/common/query_result/query-result-proto.pb.h"
#include "store/pequinstore/querysync-utils.h"
// #include "store/pequinstore/sharded-query-engine/parser/sql_parser_adapter.h"

namespace pequinstore {

std::string Server::MergeLocalAndRemotePayloads(
    const std::map<uint64_t, std::string>& local_payloads,
    const std::map<uint64_t, std::string>& remote_payloads) {
  // FOR FLAT Sharded queries, just appending results

  SQLResult merged_result;
  bool columns_set = false;
  int total_rows_affected = 0;
  std::vector<std::string> expected_columns;
  
  // TODO: Add support for order by

  auto merge_func =
      [&](const std::map<uint64_t, std::string>& payloads) {
        for (const auto& [id, payload] : payloads) {
          if (payload.empty()) {
            continue;
          }

          SQLResult parsed;
          if (!parsed.ParseFromString(payload)) {
            Warning("Parsing failed!");
            continue;
          }

          if (parsed.column_names_size() > 0) {
            if (!columns_set) {
              for (int i = 0; i < parsed.column_names_size(); ++i) {
                const std::string& column = parsed.column_names(i);

                merged_result.add_column_names(column);
                expected_columns.push_back(column);
              }

              columns_set = true;
            } else {
              UW_ASSERT(
                  parsed.column_names_size() ==
                  static_cast<int>(expected_columns.size()));

              for (int i = 0; i < parsed.column_names_size(); ++i) {
                UW_ASSERT(parsed.column_names(i) == expected_columns[i]);
              }
            }
          } else {
            continue;
          }


          for (int i = 0; i < parsed.rows_size(); ++i) {
            Row* new_row = merged_result.add_rows();
            new_row->CopyFrom(parsed.rows(i));
          }

          if (parsed.has_rows_affected()) {
            total_rows_affected += parsed.rows_affected();
          }
        }
      };

  merge_func(local_payloads);
  merge_func(remote_payloads);

  if (total_rows_affected > 0 || merged_result.rows_size() > 0) {
    merged_result.set_rows_affected(
        std::max(total_rows_affected,
                 static_cast<int>(merged_result.rows_size())));
  }

  return merged_result.SerializeAsString();
}

}