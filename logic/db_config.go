package logic

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"

	"github.com/jmoiron/sqlx"
	"github.com/mizuki1412/go-frame/pkg/class/exception"
	"github.com/mizuki1412/go-frame/pkg/library/jsonkit"
	"github.com/mizuki1412/go-frame/pkg/service/logkit"
)

type DBConfig struct {
	Pair []*Pair `json:"pair"`
}

type Pair struct {
	Host   *Host   `json:"host"`
	Target *Target `json:"target"`
}

type Host struct {
	Port     int    `json:"port"` // 监听的端口
	Username string `json:"username"`
	Password string `json:"password"`
}

type Target struct {
	Driver   string    `json:"driver"`
	Db       string    `json:"db"` // db name
	Schema   string    `json:"schema"`
	Timezone string    `json:"timezone"` // 可选，如 Asia/Shanghai，影响 timestamptz 读取时区
	Ip       string    `json:"ip"`
	Port     int       `json:"port"`
	Username string    `json:"username"`
	Password string    `json:"password"`
	DBPool   *sqlx.DB  `json:"-"`
	DBConn   *sql.Conn `json:"-"` // 会话独占的后端物理连接
}

const (
	DriverKingbase = "kingbase"
	DriverPostgres = "postgres"
)

var ConfigBean = &DBConfig{}

func OpenDBConnection(title string, target Target) Target {
	switch target.Driver {
	case DriverKingbase, DriverPostgres:
	default:
		// 不认识的驱动直接启动失败，避免带病运行到首条查询才 nil panic
		panic(exception.New(title + " 不支持的后端驱动: " + target.Driver))
	}
	connInfo := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		dsnQuoteValue(target.Ip), target.Port, dsnQuoteValue(target.Username),
		dsnQuoteValue(target.Password), dsnQuoteValue(target.Db))
	if target.Schema != "" {
		// 驱动会把连接串里未识别的参数作为启动参数发给服务端
		connInfo += " search_path=" + dsnQuoteValue(target.Schema)
	}
	if target.Timezone != "" {
		connInfo += " timezone=" + dsnQuoteValue(target.Timezone)
	}
	db, err := sqlx.Open(target.Driver, connInfo)
	if err != nil {
		panic(exception.New(title + " 数据库连接失败: " + jsonkit.ToString(maskedTarget(target))))
	}
	err = db.Ping()
	if err != nil {
		panic(exception.New(title + " 数据库ping失败: " + jsonkit.ToString(maskedTarget(target))))
	}
	// 客户端连接与后端物理连接一对一绑定：MySQL 是"一连接一会话"语义，
	// 事务状态（begin/commit）必须始终落在同一条物理连接上。
	// 这里显式取出一条连接供整个会话独占，后端断线时后续操作直接报错；
	// 若放任 database/sql 从连接池取连接，断线重连会让 begin 与后续语句
	// 落在不同连接、或 commit 落在新连接上，造成事务撕裂甚至静默丢失
	dbConn, err := db.Conn(context.Background())
	if err != nil {
		panic(exception.New(title + " 获取后端会话连接失败: " + jsonkit.ToString(maskedTarget(target))))
	}
	target.DBPool = db
	target.DBConn = dbConn
	logkit.Info(title+" 数据库连接成功", slog.String("target", jsonkit.ToString(maskedTarget(target))))
	return target
}

// dsnQuoteValue 对含空白或引号等特殊字符的值加单引号并转义（lib/pq conninfo 语法）
func dsnQuoteValue(v string) string {
	if !strings.ContainsAny(v, " \t\r\n'\\") {
		return v
	}
	return "'" + strings.ReplaceAll(strings.ReplaceAll(v, `\`, `\\`), `'`, `\'`) + "'"
}

// maskedTarget 输出日志/异常信息用的脱敏副本，避免密码明文进日志
func maskedTarget(target Target) Target {
	target.Password = "***"
	target.DBPool = nil
	target.DBConn = nil
	return target
}
