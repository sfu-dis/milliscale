#ifndef MILLISCALE_RING_H
#define MILLISCALE_RING_H
#include <vector>

#include "util.h"


class RingBuffer {
public:
    RingBuffer()
        : pointer(nullptr), head(0), tail(0), capacity_(0), wrap_around(0)
    {
    }

    RingBuffer(char* storage, const uint64_t capacity)  // storage here is just a pointer to the first byte of allocation
        : pointer(storage), head(0), tail(0), capacity_(capacity), wrap_around(capacity)
    {
    }

    void* try_reserve(const uint64_t size)
    {
        // Note that, reserve really doesn't 'reserve' anything. It just tells us where we can put our version
        // by giving us an address

        if (!pointer || size == 0 || size > capacity_) return nullptr;  // invalid sizes
        if (used != 0 && head == tail) return nullptr;  // full ring buffer, evict first

        const uint64_t current_tail = tail;
        uint64_t limit = (tail < head) ? head : capacity_;

        if (size <= limit - tail)  // subtract to avoid overflow, and <= allows exact fit
        {
            // then we are good to allocate
            tail += size;
            used += size;
        }
        else
        {
            // not enough space, we need to wrap around - i guess this gets complicated for a variable sized buffer
            // we may need to pad and then evict
            // We want the caller to evict something. Let's check to see if they already have

            if (tail >= head && size <= head)  // tail >= head here tells us if we have wrapped yet
            {
                // Since we wrap the head, we can assume that it tells us how much space is left behind by eviction
                // So if head > size, then we have enough space in front of head for our new object
                wrap_around = tail;
                tail = size;
                used += size;
                return pointer;
            }
            return nullptr;
        }
        return pointer + current_tail;
    }

    void* evict(uint64_t size)
    {
        // we assume that it is the callers responsibility to track the version sizes as we want ringbuffer to be
        // generic - that is, in VersionBuffer, we should call evict(version.size) so one version is removed. We loop
        // through the versions until we find enough space for our new allocation
        // This solves the problem where if we need to ensure more than one version has to be evicted
        // to make room for given size,
        // then we evict two whole versions rather than one version and a half of another (as an example)

        if (!pointer || size == 0 || size > used) return nullptr;

        const uint64_t end = (head < tail) ? tail : wrap_around;
        if (size > end - head) return nullptr;

        const uint64_t old_head = head;
        head += size;
        if (head == wrap_around || head == capacity_) {
            head = 0;
            wrap_around = capacity_;  // we reset the wrap around
        }

        used -= size;
        if (used == 0) {
            head = tail = 0;
            wrap_around = capacity_;
        }
        return pointer + old_head;
    }

    void* replace(uint64_t location, uint64_t reclaimed_bytes, uint64_t free_bytes, uint64_t requested_bytes)
    {
        // location is how many bytes to look forward to and
        // size is just the bytes from that location to evict
        // [--------location.....size------]
        if (!pointer || requested_bytes == 0 || requested_bytes > reclaimed_bytes || location > scan_length()
            || reclaimed_bytes > scan_length() - location)
            return nullptr;

        uint64_t start = head + location;
        uint64_t end = start + reclaimed_bytes;

        if (free_bytes > reclaimed_bytes || reclaimed_bytes - free_bytes > used)
            return nullptr;

        for (auto it = free_regions.begin(); it != free_regions.end();)
        {
            if (it->offset >= start && it->offset + it->size <= end)
            {
                it = free_regions.erase(it);
            }
            else
            {
                ++it;
            }
        }

        uint64_t leftover = reclaimed_bytes - requested_bytes;

        if (leftover != 0)
            free_regions.push_back({start + requested_bytes, leftover});

        used = used - (reclaimed_bytes - free_bytes) + requested_bytes;
        return pointer + start;
    }

    void* peek_front()
    {
        if (used == 0) return nullptr;  // empty ring
        return pointer + head;
    }

    void* peek_at(uint64_t location)
    {
        if (used == 0) return nullptr;  // empty ring
        return pointer + head + location;
    }

    uint64_t scan_length() const
    {
        uint64_t end = (head < tail) ? tail : wrap_around;
        return end - head;  // always relative to the head
    }

    uint64_t free_bytes_at(uint64_t location)
    {
        if (location >= scan_length()) return 0;

        uint64_t offset = head + location;  // scan_length is used to only check for this before wrap_around

        for (const auto& r : free_regions)
        {
            // says, free region at offset 100 to 120
            // location points at offset 115
            // then, we are inside it: (115 >= 100 and (115 - 100 < 20)
            // in that case, we return 20 - (115 - 100) = 20 - 15 = 5 (so we can skip the remaining 5)
            if (offset >= r.offset && offset - r.offset < r.size)  // are we looking inside a free region
            {
                return r.size - (offset - r.offset);  // then, return the leftover so we can skip them
            }
        }

        return 0;
    }

private:
    char* pointer;  // byte sized pointer to some memory that will be handed to us - this should never really change
    // apparently, c++17 has std::byte. can we use assume c++17?
    // I guess, we should know how much memory each ringbuffer maintains
    // do I have to worry about aligned? we have two things: 64 bytes cache align and 16 bytes alignment
    uint64_t head;
    uint64_t tail;
    const uint64_t capacity_;  // in bytes, not element count
    uint64_t wrap_around;
    uint64_t used = 0;  // keep track of used bytes

    // freelist bookkeeping: used for when we evict from inbetween
    struct FreeRegion {
        uint64_t offset;
        uint64_t size;
    };

    std::vector<FreeRegion> free_regions;  // tracks all free regions within the buffer
                                        // we may only have free regions at the request of the VB
};
#endif //MILLISCALE_RING_H
