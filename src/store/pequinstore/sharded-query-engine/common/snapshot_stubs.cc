// Minimal stubs for standalone sharded-query-engine test targets.
// These satisfy the linker for symbols pulled in by snapshot_mgr.o
// but never actually invoked by the test code paths.
//
// The real implementations live in store/pequinstore/common.cc and are
// linked into the full server binary.

#include <string>
#include "store/pequinstore/pequin-proto.pb.h"

namespace pequinstore {

std::string BytesToHex(const std::string & /*bytes*/, unsigned long /*len*/) {
  fprintf(stderr, "executing bytes to hex here\n");
  return "";
}

std::string TransactionDigest(const proto::Transaction & /*txn*/, bool /*hash_param*/) {
  fprintf(stderr, "executing txndigest here\n");
  return "";
}

}  // namespace pequinstore
