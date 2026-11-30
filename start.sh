#!/bin/sh
# Vestrail 守护启动脚本（Linux / macOS）
#
# 用法：
#   ./start.sh                       前台运行（Ctrl-C 停止）
#   nohup ./start.sh >vestrail.log 2>&1 &   后台常驻
#   ./start.sh -addr :9000           额外参数原样透传给 vestrail
#
# 它只做一件事：把 vestrail 跑起来，进程退出后按退出码决定要不要再拉起。
#
#   0      用户正常停止        → 退出循环
#   75     程序请求重启        → 立刻重跑（页面点了"一键更新"或"回滚"）
#   78     已有运行实例        → 退出循环
#   其他   崩溃                → 退避后重跑（1→2→4…最多 60 秒）
#
# 刻意不在这里做下载、SHA256 校验或换装：那些逻辑在 sh 和 bat 上要写两套，
# 而它们恰恰是最不能出错的一环——一旦换上跑不起来的二进制，本脚本会忠实地
# 反复拉起它，用户只能上机器手工救。所以校验/换装全部留在 Go 里（selfupdate 包），
# 由 vestrail 自己在启动时完成，脚本保持傻瓜化。
set -u

cd "$(dirname "$0")" || exit 1

find_engine() {
	for name in vestrail artex; do
		if [ ! -e "./$name" ] && [ ! -L "./$name" ] && [ -f "./$name.upgrade.json" ] && [ -x "./$name.old" ]; then
			# Publish only if the name is still free. Keep the backup intact.
			if ln "./$name.old" "./$name"; then
				echo "[vestrail] 已恢复启动路径 ./$name" >&2
			fi
		fi
		if [ -x "./$name" ]; then
			BIN=./$name
			return 0
		fi
	done
	echo "[vestrail] 找不到启动程序，请检查 .old 备份和 .failed 文件" >&2
	return 1
}

RESTART_CODE=75
MAX_DELAY=60

child=0
sleeper=0
stopping=0

# 转发停止信号给 vestrail 本体。
#
# 进程管理器（如 systemd）或 `kill` 通常只把 SIGTERM 发给本脚本（PID），不会转发给
# 子进程。不转发的话 vestrail 收不到信号、做不了优雅关闭，可能在被强杀前把正在跑的
# 任务断在半路。
forward() {
	stopping=1
	if [ "$child" -ne 0 ]; then
		kill -TERM "$child" 2>/dev/null || true
	fi
	if [ "$sleeper" -ne 0 ]; then
		kill -TERM "$sleeper" 2>/dev/null || true
	fi
}
trap forward INT TERM

delay=1
while [ "$stopping" -eq 0 ]; do
	find_engine || exit 1
	[ "$stopping" -eq 0 ] || break
	"$BIN" "$@" &
	child=$!
	[ "$stopping" -eq 0 ] || forward

	# 信号会打断 wait 并让它返回 >128。此时子进程其实还在做优雅关闭，
	# 必须再 wait 一次才能拿到它真正的退出码。
	wait "$child"
	code=$?
	if [ "$code" -gt 128 ]; then
		wait "$child"
		code=$?
	fi
	child=0

	if [ "$stopping" -eq 1 ]; then
		echo "[vestrail] 已停止"
		exit 0
	fi

	case "$code" in
		0)
			echo "[vestrail] 正常退出"
			exit 0
			;;
		78)
			echo "[vestrail] 已有运行实例" >&2
			exit 78
			;;
		"$RESTART_CODE")
			# 更新/回滚已就绪：重跑后 vestrail 会在启动时完成换装（见 selfupdate.Bootstrap）。
			echo "[vestrail] 请求重启（应用新版本）…"
			delay=1
			;;
		*)
			echo "[vestrail] 异常退出 (code=$code)，${delay}s 后重启" >&2
			sleep "$delay" &
			sleeper=$!
			[ "$stopping" -eq 0 ] || forward
			wait "$sleeper" 2>/dev/null || true
			if [ "$stopping" -ne 0 ]; then
				wait "$sleeper" 2>/dev/null || true
				break
			fi
			sleeper=0
			delay=$((delay * 2))
			[ "$delay" -gt "$MAX_DELAY" ] && delay=$MAX_DELAY
			;;
	esac
done
echo "[vestrail] 已停止"
