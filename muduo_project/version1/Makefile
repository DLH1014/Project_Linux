# Makefile for HTTP/HTTPS Server

CXX = g++
CXXFLAGS = -std=c++11 -Wall -Wextra -pthread -I.
LDFLAGS = -pthread

# AddressSanitizer 调试版本
ASAN_CXXFLAGS = -std=c++11 -Wall -Wextra -pthread -I. -fsanitize=address -g -O1 -fno-omit-frame-pointer
ASAN_LDFLAGS = -pthread -fsanitize=address

# OpenSSL libraries (required for HTTPS)
SSL_LIBS = -lssl -lcrypto

# Compression libraries
COMPRESS_LIBS = -lz

# Default target
all: https_server

# Main server executable
https_server: main.cc total_http.hpp total_server.hpp ssl_wrapper.hpp config.hpp compressor.hpp
	$(CXX) $(CXXFLAGS) -o https_server main.cc $(SSL_LIBS) $(COMPRESS_LIBS) $(LDFLAGS)

# HTTP-only version (without SSL support)
http_server: main.cc total_http.hpp total_server.hpp config.hpp
	$(CXX) $(CXXFLAGS) -DNO_SSL -o http_server main.cc $(LDFLAGS)

# Clean build artifacts
clean:
	rm -f https_server http_server *.o

# Run HTTP server
run-http: http_server
	./http_server

# Run HTTPS server
run-https: https_server
	./https_server

# Test HTTP
test-http:
	curl -v http://localhost:8085/hello

# Test HTTPS (insecure mode)
test-https:
	curl -k -v https://localhost:8443/hello

# GTest 单元测试
TEST_LIBS = -lgtest -lgtest_main
test_probe: test_probe.cc total_http.hpp total_server.hpp ssl_wrapper.hpp config.hpp compressor.hpp
	$(CXX) $(CXXFLAGS) -o test_probe test_probe.cc $(TEST_LIBS) $(SSL_LIBS) $(COMPRESS_LIBS) $(LDFLAGS)

test: test_probe
	./test_probe

# Generate test certificates
certs:
	openssl req -x509 -newkey rsa:2048 -keyout key.pem -out cert.pem -days 365 -nodes -subj "/C=CN/ST=Beijing/L=Beijing/O=Test/OU=Test/CN=localhost"

.PHONY: all clean run-http run-https test-http test-https certs