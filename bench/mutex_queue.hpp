#pragma once
// A deliberately plain baseline with the same interface as marpul::RingBuffer:
// a bounded circular buffer protected by one std::mutex. Producers retry (and
// yield) when it is full, matching RingBuffer's "wait, don't drop" policy, so
// the comparison isolates the cost of the locking scheme.
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <mutex>
#include <thread>
#include <vector>

namespace bench {

template <size_t SlotBytes, size_t Capacity>
class MutexQueue {
    struct Item {
        uint8_t  data[SlotBytes];
        uint32_t size;
    };
    std::vector<Item> items_{Capacity};
    std::mutex        m_;
    size_t            head_{0}, count_{0};

public:
    bool publish(const uint8_t* data, uint32_t size) {
        if (size == 0 || size > SlotBytes) return false;
        for (;;) {
            {
                std::lock_guard<std::mutex> lock(m_);
                if (count_ < Capacity) {
                    Item& it = items_[(head_ + count_) % Capacity];
                    std::memcpy(it.data, data, size);
                    it.size = size;
                    ++count_;
                    return true;
                }
            }
            std::this_thread::yield();
        }
    }

    template <typename Handler>
    bool consume_one(Handler&& handler) {
        Item it;
        {
            std::lock_guard<std::mutex> lock(m_);
            if (count_ == 0) return false;
            it = items_[head_];
            head_ = (head_ + 1) % Capacity;
            --count_;
        }
        handler(static_cast<const uint8_t*>(it.data), it.size);
        return true;
    }
};

}  // namespace bench
