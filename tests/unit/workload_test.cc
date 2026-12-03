#include "lock/bench/kv_workload.h"
#include "lock/bench/workload.h"
#include <cassert>
int main() {
    lock::KvKeys keys(300, 1025), other_client(300, 1025);
    for (size_t i = 0; i < 300; ++i) {
        const auto& key = keys.key(i);
        assert(key.size() == 1025 && key == other_client.key(i));
        assert(static_cast<unsigned char>(key[key.size() - 2]) == (i >> 8));
        assert(static_cast<unsigned char>(key.back()) == (i & 0xff));
    }
    for (const char* dist : {"uniform", "zipf_0.5", "zipf_0.99"}) {
        lock::LockPicker a(1000,dist,7654), b(1000,dist,7654);
        for (int i=0;i<10000;++i) {
            auto x = a.next();
            assert(x < 1000);
            assert(x == b.next());
        }
    }
}
