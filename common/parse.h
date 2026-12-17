#pragma once

#include <charconv>
#include <concepts>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace mdd::common {

class Arguments {
 public:
  Arguments(int argc, char** argv, std::string* error) : argc_(argc), argv_(argv), error_(error) {}

  bool Next(std::string& flag) {
    if (index_ >= argc_) return false;
    flag = argv_[index_++];
    return true;
  }

  bool Read(std::string& out) {
    const auto value = Value();
    if (value.empty()) return false;
    out = value;
    return true;
  }

  bool Read(std::vector<std::string>& values) {
    const auto value = Value();
    if (value.empty()) return false;
    values.emplace_back(value);
    return true;
  }

  template <std::unsigned_integral T>
  bool Read(T& out) {
    const auto value = Value();
    if (value.empty()) return false;
    const auto* end = value.data() + value.size();
    const auto result = std::from_chars(value.data(), end, out);
    if (result.ec == std::errc{} && result.ptr == end) return true;
    if (error_)
      *error_ =
          std::string("invalid numeric value for ") + argv_[index_ - 2] + ": " + argv_[index_ - 1];
    return false;
  }

 private:
  std::string_view Value() {
    if (index_ >= argc_ || !*argv_[index_] || std::string_view(argv_[index_]).starts_with("--")) {
      if (error_) *error_ = std::string("missing value for ") + argv_[index_ - 1];
      return {};
    }
    return argv_[index_++];
  }

  int argc_;
  char** argv_;
  std::string* error_;
  int index_ = 1;
};

}  // namespace mdd::common
