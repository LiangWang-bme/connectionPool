#pragma once
#include <iostream>
#include<string>
#include<queue>
#include <mutex>
#include <atomic>
#include<condition_variable>
#include<ctime>
#include "mysql.h"

#define LOG(str) \
		std::cout << __FILE__ << " : " << __LINE__  << \
		__TIMESTAMP__ << " : " << str << std::endl;

/*
* MySQL数据库操作类
*/
class Connection
{
public:
	Connection();

	~Connection();

	bool connect(std::string ip, unsigned short port, std::string user, std::string password,
		std::string dbname);
	
	bool update(const std::string& sql);
	
	MYSQL_RES* query(std::string sql);

public:

	void refreshAliveTime() { _aliveTime = clock(); }
	clock_t getConstTime()const { return clock() - _aliveTime; }

private:
	MYSQL* _conn; //表示和MySQL Server建立一条连接

	clock_t _aliveTime;
};


/*
* 数据库连接池相关的操作
*/
class ConnectionPool
{
public:
	static ConnectionPool* getConnectionPool();
	std::shared_ptr<Connection> getConnection();
private:
	ConnectionPool();
	bool loadConfigFile();
	void produceConnection();
	void scanConnection();
	
	std::string _ip;
	std::string _user;
	std::string _password;
	std::string _dbname;
	size_t _port;
	
	size_t _initConnectionNum;
	size_t _maxConnectionNum;
	size_t _connectionTimeOut;
	size_t _maxConnectionIdelTime;

	std::mutex _ConnectMutex;
	std::queue<std::shared_ptr<Connection>> _connectionQue;
	std::atomic_uint _connectionSize;
	std::condition_variable _cv;


};