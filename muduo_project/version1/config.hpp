#ifndef __CONFIG_HPP__
#define __CONFIG_HPP__

#include <string>
#include <unordered_map>
#include <fstream>
#include <algorithm>

class ServerConfig {
public:
    ServerConfig() {}

    // 从配置文件加载， 配置文件格式: key = value ， # 开头为注释
    bool Load(const std::string& filename) {
        std::ifstream ifs(filename);
        if (!ifs.is_open()) return false;
        std::string line;
        while (std::getline(ifs, line)) {
            ParseLine(line);
        }
        return true;
    }

    int GetInt(const std::string& key, int default_val) const {
        auto it = _config_map.find(key);
        if (it == _config_map.end()) return default_val;
        return std::stoi(it->second);
    }

    std::string GetString(const std::string& key, const std::string& default_val) const {
        auto it = _config_map.find(key);
        if (it == _config_map.end()) return default_val;
        return it->second;
    }

    bool GetBool(const std::string& key, bool default_val) const {
        auto it = _config_map.find(key);
        if (it == _config_map.end()) return default_val;
        std::string val = it->second;
        std::transform(val.begin(), val.end(), val.begin(), ::tolower);
        return val == "true" || val == "yes" || val == "1";
    }

    void SetInt(const std::string& key, int val) {
        _config_map[key] = std::to_string(val);
    }

    void SetString(const std::string& key, const std::string& val) {
        _config_map[key] = val;
    }

private:
    std::unordered_map<std::string, std::string> _config_map;

    void Trim(std::string& s) {
        while (!s.empty() && (s.back() == ' ' || s.back() == '\t' || s.back() == '\r'))
            s.pop_back();
        while (!s.empty() && (s.front() == ' ' || s.front() == '\t'))
            s.erase(0, 1);
    }

    void ParseLine(std::string& line) {
        Trim(line);
        if (line.empty() || line[0] == '#') return;

        size_t pos = line.find('=');
        if (pos == std::string::npos) return;

        std::string key = line.substr(0, pos);
        std::string val = line.substr(pos + 1);
        Trim(key);
        Trim(val);

        if (!key.empty()) {
            _config_map[key] = val;
        }
    }
};

#endif // __CONFIG_HPP__
