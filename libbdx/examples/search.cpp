// Search with the library inside the program, no node running beside it. Any JSON library will do for the answer.
//   g++ -std=c++17 search.cpp -I../api -L../target/release -lbdx -o search
//   LD_LIBRARY_PATH=../target/release ./search big buck bunny
#include "bdx.h"
#include <iostream>
#include <memory>
#include <string>

static std::string quoted(const std::string &s) {
    std::string o = "\"";
    for (char c : s) {
        if (c == '"' || c == '\\') o += '\\';
        o += static_cast<unsigned char>(c) < 32 ? ' ' : c;
    }
    return o + "\"";
}

int main(int argc, char **argv) {
    std::string text;
    for (int i = 1; i < argc; i++) text += (i > 1 ? " " : "") + std::string(argv[i]);
    char *error = nullptr;
    // client: keeps nothing and answers nobody; the DHT and the router are left alone
    bdx_node *n = bdx_start(R"({"dir": "bdx-data", "role": "client", "dht": false, "router": false, "mirrors": ["https://bdx.balc.one/net"]})", &error);
    if (!n) {
        std::cerr << (error ? error : "failed") << "\n";
        bdx_free(error);
        return 1;
    }
    {
        std::unique_ptr<char, void (*)(char *)> a(bdx_call(n, "search", ("{\"text\": " + quoted(text) + ", \"limit\": 20, \"adult\": false}").c_str()), bdx_free);
        std::cout << a.get() << "\n";
    }
    bdx_stop(n);
}
