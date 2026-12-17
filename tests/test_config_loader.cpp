#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cmath>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <limits>
#include <string>
#include <thread>

#include "common/config_loader.h"
#include "common/logging.h"
#include "server/health_server.h"
#include "server/instrument_config.h"
#include "server/simulator.h"
#include "tests/test_util.h"

namespace {

mdd::InstrumentsConfig ValidConfig() {
  mdd::InstrumentsConfig config;
  auto* instrument = config.add_instruments();
  instrument->set_instrument_id("BTC-USD");
  instrument->set_publish_depth(10);
  instrument->set_tick_size(1);
  instrument->set_base_price(5000000);
  return config;
}

int TestValidation() {
  std::string error;

  mdd::InstrumentsConfig empty;
  CHECK(!mdd::common::ValidateConfig(empty, &error));

  CHECK(mdd::common::ValidateConfig(ValidConfig(), &error));

  auto no_depth = ValidConfig();
  no_depth.mutable_instruments(0)->set_publish_depth(0);
  CHECK(!mdd::common::ValidateConfig(no_depth, &error));

  auto no_tick = ValidConfig();
  no_tick.mutable_instruments(0)->set_tick_size(0);
  CHECK(!mdd::common::ValidateConfig(no_tick, &error));

  auto no_base = ValidConfig();
  no_base.mutable_instruments(0)->set_base_price(0);
  CHECK(!mdd::common::ValidateConfig(no_base, &error));

  auto negative_vol = ValidConfig();
  negative_vol.mutable_instruments(0)->set_volatility(-0.5);
  CHECK(!mdd::common::ValidateConfig(negative_vol, &error));

  auto huge_vol = ValidConfig();
  huge_vol.mutable_instruments(0)->set_volatility(1e12);
  CHECK(!mdd::common::ValidateConfig(huge_vol, &error));

  auto extreme_valid = ValidConfig();
  extreme_valid.mutable_instruments(0)->set_publish_depth(1);
  extreme_valid.mutable_instruments(0)->set_levels_per_side(4);
  extreme_valid.mutable_instruments(0)->set_base_price(1);
  extreme_valid.mutable_instruments(0)->set_tick_size(2305843009213693951LL);
  extreme_valid.mutable_instruments(0)->set_volatility(0.01);
  CHECK(mdd::common::ValidateConfig(extreme_valid, &error));

  auto overflow_ladder = extreme_valid;
  overflow_ladder.mutable_instruments(0)->set_tick_size(std::numeric_limits<int64_t>::max());
  CHECK(!mdd::common::ValidateConfig(overflow_ladder, &error));

  auto reserved = ValidConfig();
  reserved.mutable_instruments(0)->set_instrument_id("__control__");
  CHECK(!mdd::common::ValidateConfig(reserved, &error));

  auto invalid_rate = ValidConfig();
  invalid_rate.mutable_instruments(0)->set_updates_per_sec(1000000001);
  CHECK(!mdd::common::ValidateConfig(invalid_rate, &error));

  auto idle = ValidConfig();
  auto* def = idle.mutable_instruments(0);
  def->set_updates_per_sec(0);
  CHECK(mdd::common::ValidateConfig(idle, &error));
  CHECK(mdd::server::BuildRuntimeConfig(idle).instruments[0].updates_per_sec == 0);
  def->set_checksum_every_n(10);
  CHECK(!mdd::common::ValidateConfig(idle, &error));
  def->set_checksum_depth(UINT32_MAX);
  CHECK(mdd::common::ValidateConfig(idle, &error));
  def->set_burst_multiplier(5);
  def->set_burst_period_ms(200);
  def->set_burst_duty_ppm(100000);
  CHECK(!mdd::common::ValidateConfig(idle, &error));
  def->set_updates_per_sec(1000);
  CHECK(mdd::common::ValidateConfig(idle, &error));
  def->set_burst_multiplier(11);
  CHECK(!mdd::common::ValidateConfig(idle, &error));

  auto duplicate = ValidConfig();
  *duplicate.add_instruments() = duplicate.instruments(0);
  CHECK(!mdd::common::ValidateConfig(duplicate, &error));
  CHECK(error.find("duplicate") != std::string::npos);

  return 0;
}

int TestRuntimeDefaults() {
  auto config = ValidConfig();
  config.set_default_updates_per_sec(0);  // falls back to 100

  const auto runtime = mdd::server::BuildRuntimeConfig(config);
  CHECK(runtime.default_updates_per_sec == 100);
  CHECK(runtime.instruments.size() == 1);

  const auto& instrument = runtime.instruments[0];
  CHECK(instrument.symbol == "BTC-USD");     // defaults to instrument_id
  CHECK(instrument.levels_per_side == 20);   // defaults to 2 * publish_depth
  CHECK(instrument.updates_per_sec == 100);  // defaults to resolved default rate
  CHECK(instrument.volatility == 0.05);      // defaults when unset
  return 0;
}

int TestJsonLoading() {
  const auto dir = std::filesystem::temp_directory_path();
  const auto good_path =
      dir / ("mdd_config_good_" + mdd::common::ToString(mdd::common::NowNs()) + ".json");
  const auto bad_path =
      dir / ("mdd_config_bad_" + mdd::common::ToString(mdd::common::NowNs()) + ".json");

  {
    std::ofstream out(good_path);
    out << R"({"instruments":[{"instrumentId":"BTC-USD","publishDepth":10,)"
        << R"("tickSize":1,"basePrice":5000000}]})";
  }
  {
    std::ofstream out(bad_path);
    out << "{ not json";
  }

  mdd::InstrumentsConfig config;
  std::string error;
  CHECK(mdd::common::LoadConfigFromJson(good_path.string(), &config, &error));
  CHECK(config.instruments_size() == 1);

  CHECK(!mdd::common::LoadConfigFromJson(bad_path.string(), &config, &error));
  CHECK(!error.empty());

  {
    std::ofstream out(bad_path);
    out << R"({"instruments":[{"instrumentId":"X","publishDepth":1,"basePrice":100,)"
        << R"("tickSize":1,"updatesPerSecc":0}]})";
  }
  CHECK(!mdd::common::LoadConfigFromJson(bad_path.string(), &config, &error));

  CHECK(!mdd::common::LoadConfigFromJson((dir / "mdd_missing.json").string(), &config, &error));

  std::filesystem::remove(good_path);
  std::filesystem::remove(bad_path);
  return 0;
}

int TestSyntheticExpansionAndBounds() {
  std::string error;

  // basePrice = INT64_MAX - 99 passes single-instrument validation, but expanding to 2
  // synthetic instruments with stride +100 would overflow int64_t and must fail cleanly.
  mdd::InstrumentsConfig overflow_proto;
  auto* inst = overflow_proto.add_instruments();
  inst->set_instrument_id("EDGE");
  inst->set_publish_depth(1);
  inst->set_levels_per_side(4);
  inst->set_tick_size(1);
  inst->set_base_price(std::numeric_limits<int64_t>::max() - 99);
  CHECK(mdd::common::ValidateConfig(overflow_proto, &error));

  auto runtime = mdd::server::BuildRuntimeConfig(overflow_proto);
  CHECK(mdd::server::ExpandSyntheticInstruments(1, &runtime, &error));
  CHECK(!mdd::server::ExpandSyntheticInstruments(2, &runtime, &error));

  // Reducing base_price by one avoids i*100 overflow but still overflows base_price + levels*tick.
  overflow_proto.mutable_instruments(0)->set_base_price(std::numeric_limits<int64_t>::max() - 100);
  runtime = mdd::server::BuildRuntimeConfig(overflow_proto);
  CHECK(!mdd::server::ExpandSyntheticInstruments(2, &runtime, &error));

  // Largest base_price where both synthetic instruments fit within INT64_MAX - levels*tick
  // succeeds.
  overflow_proto.mutable_instruments(0)->set_base_price(std::numeric_limits<int64_t>::max() - 104);
  runtime = mdd::server::BuildRuntimeConfig(overflow_proto);
  CHECK(mdd::server::ExpandSyntheticInstruments(2, &runtime, &error));
  CHECK(runtime.instruments.size() == 2);
  mdd::server::Simulator sim(runtime, 42);
  (void)sim.GenerateIncremental("EDGE-002");
  return 0;
}

std::string ExchangeOverSocketPair(const std::function<void(int)>& writer) {
  int fds[2]{-1, -1};
  if (::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0) {
    return "";
  }
  const int server_fd = fds[0];
  const int client_fd = fds[1];

  std::thread server_thread([server_fd] {
    (void)mdd::server::HealthHttpServer::ServeClient(server_fd,
                                                     [] { return "mdd_test_metric 1\n"; });
    ::close(server_fd);
  });

  writer(client_fd);

  std::string response;
  char buf[1024];
  for (;;) {
    const ssize_t n = ::recv(client_fd, buf, sizeof(buf), 0);
    if (n <= 0) break;
    response.append(buf, static_cast<size_t>(n));
  }
  ::close(client_fd);
  server_thread.join();
  return response;
}

int TestHealthHttpServerFragmentation() {
  // Complete requests.
  const std::string ok = ExchangeOverSocketPair([](int fd) {
    const std::string req = "GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n";
    (void)::send(fd, req.data(), req.size(), 0);
  });
  CHECK(ok.find("HTTP/1.1 200 OK") == 0);

  const std::string extra = ExchangeOverSocketPair([](int fd) {
    const std::string req = "GET /healthz-extra HTTP/1.1\r\nHost: localhost\r\n\r\n";
    (void)::send(fd, req.data(), req.size(), 0);
  });
  CHECK(extra.find("HTTP/1.1 404 Not Found") == 0);

  const std::string metrics = ExchangeOverSocketPair([](int fd) {
    const std::string req = "GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n";
    (void)::send(fd, req.data(), req.size(), 0);
  });
  CHECK(metrics.find("HTTP/1.1 200 OK") == 0);
  CHECK(metrics.find("mdd_test_metric 1") != std::string::npos);

  for (const std::string version : {"HTTP/", "HTTP/1.", "HTTP/1.10", "HTTP/2.0"}) {
    const auto malformed = ExchangeOverSocketPair([&](int fd) {
      const auto line = "GET /healthz " + version + "\r\n";
      (void)::send(fd, line.data(), line.size(), 0);
    });
    CHECK(malformed.starts_with("HTTP/1.1 400"));
  }

  // Fragmented request split across delayed stream writes must reassemble to 200 OK.
  const std::string reassembled = ExchangeOverSocketPair([](int fd) {
    const std::string p1 = "GET /hea";
    const std::string p2 = "lthz?probe=1 HTTP/1.1\r\nHost: localhost\r\n\r\n";
    (void)::send(fd, p1.data(), p1.size(), 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    (void)::send(fd, p2.data(), p2.size(), 0);
  });
  CHECK(reassembled.find("HTTP/1.1 200 OK") == 0);

  // First fragment only followed by EOF -> 400 Bad Request.
  const std::string frag_eof = ExchangeOverSocketPair([](int fd) {
    const std::string req = "GET /hea";
    (void)::send(fd, req.data(), req.size(), 0);
    ::shutdown(fd, SHUT_WR);
  });
  CHECK(frag_eof.find("HTTP/1.1 400 Bad Request") == 0);

  // Incomplete line missing terminator -> 400 Bad Request (must not return 200 OK).
  const std::string incomplete = ExchangeOverSocketPair([](int fd) {
    const std::string req = "GET /healthz HTTP/1.1";
    (void)::send(fd, req.data(), req.size(), 0);
    ::shutdown(fd, SHUT_WR);
  });
  CHECK(incomplete.find("HTTP/1.1 400 Bad Request") == 0);

  // Request exceeding kMaxRequestBytes without terminator -> 431.
  const std::string oversized = ExchangeOverSocketPair([](int fd) {
    const std::string req(mdd::server::HealthHttpServer::kMaxRequestBytes + 16, 'A');
    (void)::send(fd, req.data(), req.size(), 0);
  });
  CHECK(oversized.find("HTTP/1.1 431 Request Header Fields Too Large") == 0);
  return 0;
}

}  // namespace

int main() {
  if (TestValidation() != 0) return 1;
  if (TestRuntimeDefaults() != 0) return 1;
  if (TestJsonLoading() != 0) return 1;
  if (TestSyntheticExpansionAndBounds() != 0) return 1;
  if (TestHealthHttpServerFragmentation() != 0) return 1;

  std::cout << "test_config_loader passed\n";
  return 0;
}
