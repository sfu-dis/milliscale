#include "sm-table.h"
#include "../engine.h"

namespace ermia {

std::unordered_map<std::string, TableDescriptor*> TableDescriptor::name_map;
std::unordered_map<FID, TableDescriptor*> TableDescriptor::fid_map;
std::unordered_map<std::string, UnorderedIndex*> TableDescriptor::index_map;

TableDescriptor::TableDescriptor(std::string& name)
    : name(name),
      primary_index(nullptr),
      tuple_fid(0),
      tuple_array(nullptr),
      aux_fid_(0),
      aux_array_(nullptr),
      pdest_fid(0),
      pdest_array(nullptr)
{
}

void TableDescriptor::Initialize() {
  tuple_fid = oidmgr->create_file(true);
  fid_map[tuple_fid] = this;
  tuple_array = oidmgr->get_array(tuple_fid);

  // Dedicated array for keys
  aux_fid_ = oidmgr->create_file(true);
  aux_array_ = oidmgr->get_array(aux_fid_);

  // Dedicated array for pdest of head
  pdest_fid = oidmgr->create_file(true);
  pdest_array = oidmgr->get_array(pdest_fid);
}

void TableDescriptor::SetPrimaryIndex(UnorderedIndex *index, const std::string &name) {
  ALWAYS_ASSERT(index);
  ALWAYS_ASSERT(!primary_index);
  primary_index = index;
  index_map[name] = index;
}

void TableDescriptor::AddSecondaryIndex(UnorderedIndex *index, const std::string &name) {
  ALWAYS_ASSERT(index);
  sec_indexes.push_back(index);
  index_map[name] = index;
}

void TableDescriptor::Recover(FID tuple_fid, FID aux_fid, OID himark) {
  this->tuple_fid = tuple_fid;
  aux_fid_ = aux_fid;

  // Both primary and secondary indexes point to the same descriptor
  if (!FidExists(tuple_fid)) {
    oidmgr->recreate_file(tuple_fid);
    fid_map[tuple_fid] = this;
  } else if (!oidmgr->file_exists(tuple_fid)) {
    oidmgr->recreate_file(tuple_fid);
  }
  if (!oidmgr->file_exists(aux_fid_)) {
    oidmgr->recreate_file(aux_fid_);
  }
  fid_map[aux_fid_] = this;

  ALWAYS_ASSERT(oidmgr->file_exists(tuple_fid));
  tuple_array = oidmgr->get_array(tuple_fid);
  ALWAYS_ASSERT(oidmgr->file_exists(aux_fid));
  aux_array_ = oidmgr->get_array(aux_fid_);

  oidmgr->ensure_file_size(tuple_fid, himark);
  oidmgr->ensure_file_size(aux_fid_, himark);
}
}  // namespace ermia
