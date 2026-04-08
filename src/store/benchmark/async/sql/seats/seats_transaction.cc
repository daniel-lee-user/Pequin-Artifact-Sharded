#include "store/benchmark/async/sql/seats/seats_transaction.h"

namespace seats_sql {

SEATSSQLTransaction::SEATSSQLTransaction(uint32_t timeout, bool useReflexiveQueries) : SyncTransaction(timeout), useReflexiveQueries(useReflexiveQueries) {
}

SEATSSQLTransaction::~SEATSSQLTransaction() {
}

}
