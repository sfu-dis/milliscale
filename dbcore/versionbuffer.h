#ifndef MILLISCALE_VERSIONBUFFER_H
#define MILLISCALE_VERSIONBUFFER_H
#include "ringbuffer.h"
#include "serial.h"
#include "sm-object.h"
#include "../tuple.h"
#include "sm-config.h"

constexpr int VERSION_BUFFER_CAPACITY = 200 * ermia::config::MB;  // It might be a good idea to let caller pass capacity
                                              // (so threads can ensure enough memory)
constexpr int INSPECT_ELEMENT_PAST_HEAD = 300;

class VersionBuffer {
public:
    VersionBuffer(char* memory)
        : ringbuffer_(memory, VERSION_BUFFER_CAPACITY), tag(1), scan_cursor(0)
    {
    }

    void* allocate(size_t size)
    {
        if (size == 0 || size > VERSION_BUFFER_CAPACITY) return nullptr;
        auto result = ringbuffer_.try_reserve(size);
        if (!result && tag == 255)
        {
            // basically, if we weren't able to allocate, then we probably need to evict, thus increment the generation
            // tag
            return nullptr;
        }

        // result is nullptr if we have no space; must evict
        while (!result) {
            void* current_element = nullptr;

            const uint64_t scan_length = ringbuffer_.scan_length();  // to keep this scan from wrapping around

            if (scan_cursor >= scan_length)
                scan_cursor = 0;
            uint64_t location = scan_cursor;  // start scanning from the previous end position
            uint64_t candidate_start = 0;  // we will use this to track where to start evicting from. this helps
            // with evicting multiple objects
            uint64_t candidate_bytes = 0;  // bytes we got from evicting one or more objects
            uint64_t candidate_free_bytes = 0;  // any free regions we are using from inbetween
            uint64_t blocked_objects = 0;

            const uint64_t search_start = location;

            // we may need to evict multiple objects to get enough size
            while (candidate_bytes < size && blocked_objects < INSPECT_ELEMENT_PAST_HEAD && location < scan_length) {
                // because we guard by scan_length, we know we won't have a wrapping behavior in the ring
                uint64_t hole = ringbuffer_.free_bytes_at(location);
                if (hole != 0)
                {
                    // so, our location fell inbetween a free region
                    if (candidate_bytes == 0) candidate_start = location;

                    candidate_bytes += hole;
                    candidate_free_bytes += hole;
                    location += hole;
                    continue;
                }
                current_element = ringbuffer_.peek_at(location);  // starts with location = 0, which is head
                if (!current_element) return nullptr;
                auto* obj = static_cast<ermia::Object*>(current_element);
                auto* tuple = reinterpret_cast<ermia::dbtuple*>(obj->GetPayload());
                uint64_t bytes = ermia::align_up(sizeof(ermia::Object) + sizeof(ermia::dbtuple) + tuple->size);

                if (!can_evict(obj)) {
                    // Current object is not commited yet, we should try the next one
                    candidate_bytes = 0;  // reset, since we need a contiguous list of objects to evict
                    candidate_free_bytes = 0;
                    blocked_objects++;
                }
                else {
                    if (candidate_bytes == 0) candidate_start = location;
                    candidate_bytes += bytes;
                }

                location += bytes;
            }

            if (candidate_bytes < size) return nullptr;

            // we scanned before to find all the objects we can evict (contiguous). replace them
            result = ringbuffer_.replace(candidate_start, candidate_bytes, candidate_free_bytes, size);
            if (result)
            {
                ++tag;
                scan_cursor = candidate_start + candidate_bytes;  // put cursor to the end of newly replaced objects
            }
            return result;
        }

        return result;
    }

    uint8_t get_tag() const
    {
        return tag;
    }

    // Helper to see if obj is still XID, or if a log address and whether flushed to file
    static bool can_evict(ermia::Object* obj) {
        const auto csn = obj->GetCSN();
        if (csn.asi_type() != ermia::fat_ptr::ASI_CSN)
            return false;  // not committed yet

        // we check for both if it is a log and if the offset is greater which is an indication that log flushed
        // currently, we might have a situation where its commited but not flushed
        // TODO(tleon): we should incorporate the copy from log buffer into SyncLoadFromStorage, then simplify this
        return obj->GetPersistentAddress().asi_type() == ermia::fat_ptr::ASI_LOG && ermia::CSN::from_ptr(csn).offset() <
            ermia::pcommit::global_upto_csn.load(std::memory_order_acquire);
    }

private:
    RingBuffer ringbuffer_;
    uint8_t tag;  // this is a generation number, we will use this to validate object pointer
                // 0 is invalid, 1-255 values so we can safely store in fat_ptr size
                // we increment by 1 whenever we evict, so think of starting a new generation

    uint64_t scan_cursor;  // we use this to keep track of the latest eviction location so we can keep evicting
                                  // older versions rather than the newly replaced ones
};

#endif //MILLISCALE_VERSIONBUFFER_H
