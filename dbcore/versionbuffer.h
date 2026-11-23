#ifndef MILLISCALE_VERSIONBUFFER_H
#define MILLISCALE_VERSIONBUFFER_H
#include "ringbuffer.h"
#include "serial.h"
#include "sm-object.h"
#include "../tuple.h"
#include "sm-config.h"

constexpr int VERSION_BUFFER_CAPACITY = 1 * ermia::config::MB;  // It might be a good idea to let caller pass capacity
                                              // (so threads can ensure enough memory)
class VersionBuffer {
public:
    VersionBuffer(char* memory)
        : ringbuffer_(memory, VERSION_BUFFER_CAPACITY), tag(1)
    {
    }

    void* allocate(size_t size)
    {
        if (size == 0 || size > VERSION_BUFFER_CAPACITY) return nullptr;
        auto result = ringbuffer_.try_reserve(size);
        if (!result)
        {
            // basically, if we weren't able to allocate, then we probably need to evict, thus increment the generation
            // tag. Technically, this could use up generations in case we fail to evict later, but that is less
            // likely. We still need to be careful as we don't have many generation numbers to give out
            if (tag == 255) return nullptr;
            ++tag;
        }

        // result is nullptr if we have no space; must evict

        // TODO: remove; Temporary version should not evict so we can test pathway
        while (!result)
        {
            auto* first_element = ringbuffer_.peek_front();
            if (!first_element) return nullptr;

            // for now, lets assume we store Objects. Then, we would have gotten back Object*
            auto* first_obj = static_cast<ermia::Object*>(first_element);

            // TODO: we should find a better way if not commited yet, so we don't end up using a new backing container
            if (first_obj->GetCSN().asi_type() != ermia::fat_ptr::ASI_CSN)
                return nullptr;

            auto* tuple = reinterpret_cast<ermia::dbtuple*>(first_obj->GetPayload());
            uint64_t bytes = ermia::align_up(sizeof(ermia::Object) + sizeof(ermia::dbtuple) + tuple->size);
            if (!ringbuffer_.evict(bytes)) return nullptr;
            result = ringbuffer_.try_reserve(size);
        }

        return result;
    }

    uint8_t get_tag() const
    {
        return tag;
    }

private:
    RingBuffer ringbuffer_;
    uint8_t tag;  // this is a generation number, we will use this to validate object pointer
                // 0 is invalid, 1-255 values so we can safely store in fat_ptr size
                // we increment by 1 whenever we evict, so think of starting a new generation
};

#endif //MILLISCALE_VERSIONBUFFER_H
