// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef MOCK_URMA_H
#define MOCK_URMA_H

#include <cstdint>
#include <vector>

namespace mooncake {
namespace mock_urma {

struct Registration {
    uint64_t va;
    uint64_t length;
    uint32_t access;
};

struct Counters {
    uint64_t import_calls;
    uint64_t post_send_calls;
};

// Returns the segment registrations recorded by the mock URMA API, in order.
std::vector<Registration> getRegistrations();
void clearRegistrations();
Counters getCounters();
void resetCounters();

}  // namespace mock_urma
}  // namespace mooncake

#endif  // MOCK_URMA_H
