#include "connectionPool.h"
#include <memory>
#include <fstream>
#include <map>
#include <algorithm>
#include <thread>
#include <functional>
#include "mysql.h"

Connection::Connection()
{
	_conn = mysql_init(nullptr);
}

Connection::~Connection()
{
	if (_conn != nullptr)
		mysql_close(_conn);
}
// 连接数据库
bool Connection::connect(std::string ip, unsigned short port, std::string user, std::string password,
	std::string dbname)
{
	MYSQL* p = mysql_real_connect(_conn, ip.c_str(), user.c_str(),
		password.c_str(), dbname.c_str(), port, nullptr, 0);
	return p != nullptr;
}
// 更新操作 insert、delete、update
bool Connection::update(const std::string& sql)
{
	if (mysql_query(_conn, sql.c_str()))
	{
		LOG("Update Failed:" + sql);
		return false;
	}
	return true;
}
// 查询操作 select
MYSQL_RES* Connection::query(std::string sql)
{
	if (mysql_query(_conn, sql.c_str()))
	{
		LOG("Select Failed:" + sql);
		return nullptr;
	}
	return mysql_use_result(_conn);
}



ConnectionPool* ConnectionPool::getConnectionPool()
{
	static ConnectionPool m_connectionPool;
	return &m_connectionPool;
}

bool ConnectionPool::loadConfigFile()
{
    std::ifstream file("ConnectionPool_configFile.ini");
    if (!file.is_open()) {
        LOG("ConfigFile is not exist!");
        return false;
    }

    std::map<std::string, std::string> configMap;
    std::string line;

    while (std::getline(file, line)) {
        // 移除行首尾的空白字符
        line.erase(0, line.find_first_not_of(" \t"));
        line.erase(line.find_last_not_of(" \t") + 1);

        if (line.empty() || line[0] == '#') continue; // 跳过空行和注释

        size_t equalsPos = line.find('=');
        if (equalsPos != std::string::npos) {
            std::string key = line.substr(0, equalsPos);
            std::string value = line.substr(equalsPos + 1);

            // 移除键值对的空白字符
            key.erase(0, key.find_first_not_of(" \t"));
            key.erase(key.find_last_not_of(" \t") + 1);
            value.erase(0, value.find_first_not_of(" \t"));
            value.erase(value.find_last_not_of(" \t") + 1);

            configMap[key] = value;
        }
    }

    this->_port = std::stoi(configMap["port"]);
    this->_ip = configMap["ip"];
    this->_user = configMap["user"];
    this->_password = configMap["password"];
    this->_dbname = configMap["dbname"];
    this->_initConnectionNum = std::stoi(configMap["initConnectionNum"]);
    this->_maxConnectionNum = std::stoi(configMap["maxConnectionNum"]);
    this->_connectionTimeOut = std::stoi(configMap["connectionTimeOut"]);
    this->_maxConnectionIdelTime = std::stoi(configMap["maxConnectionIdelTime"]);

    return true;
}

void ConnectionPool::produceConnection()
{
    for (;;)
    {
        std::unique_lock<std::mutex>lock(_ConnectMutex);
        while (!_connectionQue.empty())
        {
            _cv.wait(lock);
        }
        if (_connectionSize < _maxConnectionNum)
        {
            std::shared_ptr<Connection> sp = std::make_shared<Connection>();
            bool newConnectionFlag = sp->connect(_ip, _port, _user, _password, _dbname);
            if (!newConnectionFlag)
            {
                LOG("Create newConnection Failed!");
                break;
            }
            else
            {
                _connectionQue.push(sp);
                sp->refreshAliveTime();
                _connectionSize++;
                _cv.notify_all();
            }
            
        }
    }
}

void ConnectionPool::scanConnection()
{
    for (;;)
    {
        std::this_thread::sleep_for(std::chrono::seconds(_maxConnectionIdelTime));
        std::unique_lock<std::mutex>lock(_ConnectMutex);
        while (_connectionSize > _initConnectionNum)
        {
            std::shared_ptr<Connection> sp = _connectionQue.front();
            if ((sp->getConstTime() >= (_maxConnectionIdelTime * 1000)) && !_connectionQue.empty())
            {
                _connectionQue.pop();
                _connectionSize--;
            }
            else
            {
                break;
            }
        }

    }
}


std::shared_ptr<Connection> ConnectionPool::getConnection()
{
    std::unique_lock<std::mutex>lock(_ConnectMutex);
    while(_connectionQue.empty())
    {
        //超时返回        
        if (std::cv_status::timeout == _cv.wait_for(lock, std::chrono::milliseconds(this->_connectionTimeOut)))
        {
            if (_connectionQue.empty())
            {
                LOG("getConnection Time Out!");
                lock.unlock();
                return nullptr;
            }
        }

    }

    auto sp = _connectionQue.front();
    //不释放资源，而是把资源归还到连接池队列中
    std::shared_ptr<Connection> p(sp.get(),
        [this,sp](Connection*) {
            std::lock_guard<std::mutex>lock(_ConnectMutex);
            _connectionQue.push(sp);
            sp->refreshAliveTime();
            _connectionSize++;
        });
    _connectionQue.pop();
    _connectionSize--;
    if (_connectionQue.empty())
    {
        _cv.notify_all();
    }
    return p;

}

ConnectionPool::ConnectionPool()
{
    if (!loadConfigFile())
    {
        return;
    }

    for (size_t i = 0; i < _initConnectionNum; ++i)
    {
        std::shared_ptr<Connection> sp = std::make_shared<Connection>();
        sp->connect(_ip,_port,_user,_password,_dbname);
        _connectionQue.push(sp);
        sp->refreshAliveTime();
        _connectionSize++;
    }

    std::thread produceThread(std::bind(&ConnectionPool::produceConnection, this));
    produceThread.detach();

    std::thread scanThread(std::bind(&ConnectionPool::scanConnection, this));
    scanThread.detach();

}