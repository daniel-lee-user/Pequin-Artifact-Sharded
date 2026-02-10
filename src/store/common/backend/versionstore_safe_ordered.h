/***********************************************************************
 *
 * Copyright 2021 Florian Suri-Payer <fsp@cs.cornell.edu>
 *                Matthew Burke <matthelb@cs.cornell.edu>
 *
 * Permission is hereby granted, free of charge, to any person
 * obtaining a copy of this software and associated documentation
 * files (the "Software"), to deal in the Software without
 * restriction, including without limitation the rights to use, copy,
 * modify, merge, publish, distribute, sublicense, and/or sell copies
 * of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 * 
 * The above copyright notice and this permission notice shall be
 * included in all copies or substantial portions of the Software.
 * 
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
 * EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
 * MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
 * NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS
 * BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN
 * ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
 * CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 *
 **********************************************************************/

/////////////////////NOTE: IT IS UNSAFE IF MORE THAN 1 WRITER!!!!
//XXX IF TRYING TO ADD MORE WRITERS: ADD MUTEXES BACK

#ifndef _VERSIONED_KV_STORE_ORDERED_
#define _VERSIONED_KV_STORE_ORDERED_

#include "lib/assert.h"
#include "lib/message.h"
#include "store/common/timestamp.h"

#include <set>
#include <map>
#include <unordered_map>
#include <mutex>
#include <shared_mutex>
#include <sys/time.h>
#include "tbb/concurrent_map.h"
#include "tbb/concurrent_hash_map.h"
#include "tbb/concurrent_set.h"

template<class T, class V>
class VersionedKVStore {
 public:
  VersionedKVStore();
  ~VersionedKVStore();

  long int lock_time;
  int KVStore_size();
  void KVStore_Reserve(int size);

  bool get(const std::string &key, std::pair<T, V> &value);
  bool get(const std::string &key, const T &t, std::pair<T, V> &value);
  bool getRange(const std::string &key, const T &t, std::pair<T, T> &range);
  bool getCommittedAfter(const std::string &key, const T &t,
      std::vector<std::pair<T, V>> &values);
  bool getPreceedingCommit(const std::string &key,
    const T &t, std::pair<T, V> &value);
  void put(const std::string &key, const V &v, const T &t);
  bool getUpperBound(const std::string& key, const T& t, T& result);

  void testLatestCommits(const std::string &key,
    const T &t, std::vector<std::pair<T, V>> &values);

 private:
  struct VersionedValue {
    T write;
    V value;

    VersionedValue(const T &commit) : write(commit) { };
    VersionedValue(const T &commit, const V &val) : write(commit), value(val) { };

    friend bool operator> (const VersionedValue &v1, const VersionedValue &v2) {
        return v1.write > v2.write;
    };
    friend bool operator< (const VersionedValue &v1, const VersionedValue &v2) {
        return v1.write < v2.write;
    };
  };

  /* Global store which keeps key -> (timestamp, value) list. */

  //XXX make sets/map concurrent too.
  typedef tbb::concurrent_map<std::string, std::set<VersionedValue>> storeMap;
  storeMap store;

  bool inStore(const std::string &key);
  void getValue(const std::string &key, const T &t,
      typename std::set<VersionedKVStore<T, V>::VersionedValue>::iterator &it);
};

template<class T, class V>
VersionedKVStore<T, V>::VersionedKVStore() {
  //Notice("USING THREAD SAFE VERSIONSTORE");
  lock_time = 0;
}

template<class T, class V>
VersionedKVStore<T, V>::~VersionedKVStore() { }

template<class T, class V>
int VersionedKVStore<T, V>::KVStore_size() {
    return store.size();
 }

 template<class T, class V>
 void VersionedKVStore<T, V>::KVStore_Reserve(int size) {
     //store.reserve(size);
     return;
  }

template<class T, class V>
bool VersionedKVStore<T, V>::inStore(const std::string &key) {
  //std::shared_lock lock(storeMutex);
  return store.count(key) > 0;
}

template<class T, class V>
void VersionedKVStore<T, V>::getValue(const std::string &key, const T &t,
    typename std::set<VersionedKVStore<T, V>::VersionedValue>::iterator &it) {
  //std::shared_lock lock(storeMutex);
  //std::cerr << "find upper of: " << t.getTimestamp() << std::endl;
  VersionedKVStore<T, V>::VersionedValue v(t);
  auto map_it = store.find(key);
  if (map_it == store.end()) {
    it = std::set<VersionedKVStore<T, V>::VersionedValue>().end();
    return;
  }
  it = map_it->second.upper_bound(v);  
  //TODO: Change get to use lower_bound? Do we want latest version <= TS (use upper_bound), or latest version < TS (use lower_bound)?

  // for(auto &v_val: map_it->second){
  //    std::cerr << "all vals: " << v_val.write.getTimestamp() << std::endl;
  // }

  // if there is no valid version at this timestamp
  if (it == map_it->second.begin()) {
      it = map_it->second.end();
  } else {
      it--;
      //std::cerr << "next: " << it->write.getTimestamp() << std::endl;
  }
}

/* Returns the most recent value and timestamp for given key.
 * Error if key does not exist. */
template<class T, class V>
bool VersionedKVStore<T, V>::get(const std::string &key,
    std::pair<T, V> &value) {
  // check for existence of key in store
  if (inStore(key)) {
    auto map_it = store.find(key);
    if (map_it != store.end() && !map_it->second.empty()) {
      VersionedKVStore<T, V>::VersionedValue v = *(map_it->second.rbegin());
      value = std::make_pair(v.write, v.value);
      return true;
    }
  }
  return false;
}

/* Returns the value valid at given timestamp.
 * Error if key did not exist at the timestamp. */
template<class T, class V>
bool VersionedKVStore<T, V>::get(const std::string &key, const T &t,
    std::pair<T, V> &value) {

  if (inStore(key)) {
    typename std::set<VersionedKVStore<T, V>::VersionedValue>::iterator it;
    getValue(key, t, it);

    auto map_it = store.find(key);
    if (map_it != store.end() && it != map_it->second.end()) {
      value = std::make_pair((*it).write, (*it).value);
      return true;
    }
  }
  return false;
}

template<class T, class V>
bool VersionedKVStore<T, V>::getRange(const std::string &key, const T &t,
    std::pair<T, T> &range) {

  if (inStore(key)) {
    typename std::set<VersionedKVStore<T, V>::VersionedValue>::iterator it;
    getValue(key, t, it);

    auto map_it = store.find(key);
    if (map_it != store.end() && it != map_it->second.end()) {
      range.first = (*it).write;
      it++;
      if (it != map_it->second.end()) {
        range.second = (*it).write;
      }
      return true;
    }
  }
  return false;
}

template<class T, class V>
bool VersionedKVStore<T, V>::getUpperBound(const std::string& key, const T& t, T& result) {

  VersionedKVStore<T, V>::VersionedValue v(t);
  auto& value_set = store[key];  // Will create entry if doesn't exist
  auto it = value_set.upper_bound(v);

  // if there is no valid version at this timestamp
  if (it == value_set.end()) {
    return false;
  } else {
    result = (*it).write;
    return true;
  }

}

template<class T, class V>
void VersionedKVStore<T, V>::put(const std::string &key, const V &value,
    const T &t) {
  // Key does not exist. Create a list and an entry.
  auto& value_set = store[key];  // Will create entry if doesn't exist
  // bool fresh = store.insert(a, key);
  // if(!fresh){
  //   std::cerr << "Inserting key " << key << " twice!" << std::endl;
  //   Panic("Quit");
  // }
  value_set.insert(VersionedKVStore<T, V>::VersionedValue(t, value));
}

template<class T, class V>
bool VersionedKVStore<T, V>::getCommittedAfter(const std::string &key,
    const T &t, std::vector<std::pair<T, V>> &values) {

  VersionedKVStore<T, V>::VersionedValue v(t);
  auto map_it = store.find(key);
  if (map_it != store.end()) {
    auto setItr = map_it->second.upper_bound(v);
    while (setItr != map_it->second.end()) {
      values.push_back(std::make_pair(setItr->write, setItr->value));
      setItr++;
    }
    return true;
  }
  return false;
}

//Note: Could just use get function...
template<class T, class V>
bool VersionedKVStore<T, V>::getPreceedingCommit(const std::string &key,
    const T &t, std::pair<T, V> &value) {  //Get last write before Time T

  VersionedKVStore<T, V>::VersionedValue v(t);
  auto map_it = store.find(key);
  if (map_it != store.end()) {
    auto setItr = map_it->second.lower_bound(v);  //First itr >= T
    if(setItr == map_it->second.begin()) {    //there exists no write < T // all values are > timestamp ==> return false
      return false;  
    }
    else{ //there is a write < T, decrement itr once.  
      setItr--;                              //First itr < T
      if(setItr != map_it->second.end()){
        value = std::make_pair(setItr->write, setItr->value);
        return true;
      }
    }
  }
  return false;
}


//FIXME: REMOVE TEST   //TODO: MAybe check starting from upper bound?
template<class T, class V>
void VersionedKVStore<T, V>::testLatestCommits(const std::string &key,
    const T &t, std::vector<std::pair<T, V>> &values) {  //Get last writes

  auto map_it = store.find(key);
  if (map_it != store.end()) {
    int count = 0;
    for(auto itr = map_it->second.rbegin(); itr != map_it->second.rend(); ++itr){
        count++;
        values.push_back(std::make_pair(itr->write, itr->value));
        if(count == 10) return;
    }
  }
}


    ///

#endif  /* _VERSIONED_KV_STORE_ORDERED_ */
