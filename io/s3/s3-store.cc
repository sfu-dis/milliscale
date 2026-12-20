// Amazon S3 implementation of io::ObjectStore. Only compiled with -DWITH_S3=ON.

#include <mutex>
#include <sstream>

#include <aws/core/Aws.h>
#include <aws/core/utils/logging/LogLevel.h>
#include <aws/core/utils/stream/PreallocatedStreamBuf.h>
#include <aws/s3/S3Client.h>
#include <aws/s3/model/GetObjectRequest.h>
#include <aws/s3/model/ListObjectsV2Request.h>
#include <aws/s3/model/PutObjectRequest.h>
#include <glog/logging.h>

#include "../backends.h"
#include "../remote/remote-backend.h"

namespace ermia {
namespace io {

namespace {

class S3Store : public ObjectStore {
 public:
  explicit S3Store(const std::vector<std::string> &buckets)
      : buckets_(buckets), client_(std::make_unique<Aws::S3::S3Client>()) {}

  bool put(uint32_t bucket, const std::string &key, const char *buf,
           uint64_t size, uint64_t offset) override {
    Upload up(buckets_[bucket], key, buf, size, offset);
    auto outcome = client_->PutObject(up.request);
    LOG_IF(WARNING, !outcome.IsSuccess())
        << "S3 PutObject " << buckets_[bucket] << "/" << key << ": "
        << outcome.GetError().GetMessage();
    return outcome.IsSuccess();
  }

  bool put_async(uint32_t bucket, const std::string &key, const char *buf,
                 uint64_t size, uint64_t offset,
                 std::function<void(bool)> done) override {
    // Keep the upload stream alive until the SDK is done with it
    auto up = std::make_shared<Upload>(buckets_[bucket], key, buf, size, offset);
    client_->PutObjectAsync(
        up->request,
        [up, done](const Aws::S3::S3Client *,
                   const Aws::S3::Model::PutObjectRequest &,
                   const Aws::S3::Model::PutObjectOutcome &outcome,
                   const std::shared_ptr<const Aws::Client::AsyncCallerContext>
                       &) {
          LOG_IF(ERROR, !outcome.IsSuccess())
              << "S3 PutObjectAsync failed: "
              << outcome.GetError().GetMessage();
          done(outcome.IsSuccess());
        });
    return true;
  }

  int64_t get(uint32_t bucket, const std::string &key, char *buf,
              uint64_t size, uint64_t offset) override {
    Aws::S3::Model::GetObjectRequest request;
    request.SetBucket(buckets_[bucket]);
    request.SetKey(key);
    request.SetRange("bytes=" + std::to_string(offset) + "-" +
                     std::to_string(offset + size - 1));
    auto outcome = client_->GetObject(request);
    if (!outcome.IsSuccess()) {
      if (outcome.GetError().GetResponseCode() ==
          Aws::Http::HttpResponseCode::REQUESTED_RANGE_NOT_SATISFIABLE) {
        return 0;
      }
      LOG(WARNING) << "S3 GetObject " << buckets_[bucket] << "/" << key
                   << ": " << outcome.GetError().GetMessage();
      return -1;
    }
    auto &body = outcome.GetResult().GetBody();
    body.read(buf, size);
    return body.gcount();
  }

  bool get_all(uint32_t bucket, const std::string &key,
               std::string &out) override {
    Aws::S3::Model::GetObjectRequest request;
    request.SetBucket(buckets_[bucket]);
    request.SetKey(key);
    auto outcome = client_->GetObject(request);
    if (!outcome.IsSuccess()) {
      const auto &err = outcome.GetError();
      if (err.GetErrorType() == Aws::S3::S3Errors::NO_SUCH_KEY ||
          err.GetExceptionName() == "NoSuchKey") {
        return false;
      }
      LOG(FATAL) << "S3 GetObject " << buckets_[bucket] << "/" << key << ": "
                 << err.GetMessage();
    }
    std::ostringstream body;
    body << outcome.GetResult().GetBody().rdbuf();
    out = body.str();
    return true;
  }

  std::vector<ObjectInfo> list(uint32_t bucket) override {
    std::vector<ObjectInfo> out;
    Aws::S3::Model::ListObjectsV2Request request;
    request.SetBucket(buckets_[bucket]);
    while (true) {
      auto outcome = client_->ListObjectsV2(request);
      LOG_IF(FATAL, !outcome.IsSuccess())
          << "S3 ListObjectsV2 " << buckets_[bucket] << ": "
          << outcome.GetError().GetMessage();
      const auto &result = outcome.GetResult();
      for (const auto &object : result.GetContents()) {
        out.push_back({object.GetKey(), static_cast<uint64_t>(object.GetSize())});
      }
      if (!result.GetIsTruncated()) {
        break;
      }
      request.SetContinuationToken(result.GetNextContinuationToken());
    }
    return out;
  }

 private:
  // A PutObjectRequest whose body streams directly from the caller's buffer
  struct Upload {
    Upload(const std::string &bucket, const std::string &key, const char *buf,
           uint64_t size, uint64_t offset)
        : psb(Aws::MakeShared<Aws::Utils::Stream::PreallocatedStreamBuf>(
              "upload",
              reinterpret_cast<unsigned char *>(const_cast<char *>(buf)),
              size)) {
      request.SetBucket(bucket);
      request.SetKey(key);
      request.SetBody(Aws::MakeShared<Aws::IOStream>("upload", psb.get()));
      request.SetContentLength(size);
      if (offset > 0) {
        request.SetWriteOffsetBytes(offset);
      }
    }
    std::shared_ptr<Aws::Utils::Stream::PreallocatedStreamBuf> psb;
    Aws::S3::Model::PutObjectRequest request;
  };

  const std::vector<std::string> buckets_;
  std::unique_ptr<Aws::S3::S3Client> client_;
};

}  // namespace

std::unique_ptr<Backend> make_s3_backend(const Options &opts) {
  LOG_IF(FATAL, opts.buckets.empty()) << "S3 backend needs at least one bucket";

  static Aws::SDKOptions sdk_options;
  static std::once_flag once;
  std::call_once(once, [&] {
    sdk_options.loggingOptions.logLevel = Aws::Utils::Logging::LogLevel::Off;
    Aws::InitAPI(sdk_options);
  });

  // Owned by the backend's make_store closure; outlives every store
  auto buckets = std::make_shared<std::vector<std::string>>(opts.buckets);

  RemoteConfig cfg;
  cfg.name = "s3";
  cfg.num_buckets = buckets->size();
  cfg.can_append = !opts.general_bucket;
  cfg.mode = opts.remote_mode;
  cfg.make_store = [buckets]() -> std::unique_ptr<ObjectStore> {
    return std::make_unique<S3Store>(*buckets);
  };
  return make_remote_backend(std::move(cfg));
}

}  // namespace io
}  // namespace ermia
