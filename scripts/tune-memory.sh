#!/bin/bash
# =============================================================================
# tune-memory.sh  —— 三节点大数据组件内存压缩脚本
#
# 用法:  bash tune-memory.sh <role>
#        role: master (hadoop102) | rm (hadoop103) | snn (hadoop104)
#
# 做四件事:
#   1. 为每个 JVM 组件显式指定小堆(-Xms=-Xmx), 禁止默认的 "1/4 物理内存"
#   2. 收紧 HBase / Kafka / Doris 的缓存与保留策略
#   3. 关闭图形界面与无关服务, 释放 ~500MB/节点
#   4. 增加 4GB swap + 内核参数, 作为过载时的兜底
#
# 所有被修改的文件都备份到 /opt/module/conf-memory-backup-<时间戳>/
# =============================================================================
set -u

ROLE="${1:-}"
if [ -z "$ROLE" ]; then echo "用法: $0 <master|rm|snn>"; exit 1; fi

TS=$(date +%Y%m%d-%H%M%S)
BACKUP="/opt/module/conf-memory-backup-$TS"
mkdir -p "$BACKUP"
log(){ echo "[TUNE][$ROLE] $*"; }

backup(){
  local f="$1"
  [ -e "$f" ] || return 0
  mkdir -p "$BACKUP$(dirname "$f")"
  cp -a "$f" "$BACKUP$f"
}

# -----------------------------------------------------------------------------
# 0. swap + 内核参数
# -----------------------------------------------------------------------------
log "配置 swap 与内核参数"
# 注意: XFS 上 fallocate 产生的文件带 hole, swapon 会报 "swapfile has holes",
# 必须用 dd 实写。
if [ "$(stat -c%s /swapfile 2>/dev/null || echo 0)" -ne 4294967296 ]; then
  swapoff /swapfile >/dev/null 2>&1
  rm -f /swapfile
  dd if=/dev/zero of=/swapfile bs=1M count=4096 status=none
  chmod 600 /swapfile
  mkswap /swapfile >/dev/null
fi
swapon /swapfile 2>/dev/null || true
grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap defaults 0 0' >> /etc/fstab

cat > /etc/sysctl.d/99-bigdata-memory.conf <<'EOF'
# 内存紧张时优先回收页缓存, 尽量不换出匿名页
vm.swappiness = 10
# 让 Doris BE / Redis 能按 mem_limit 预留虚拟地址
vm.overcommit_memory = 1
# Doris BE 需要较大的 mmap 数量
vm.max_map_count = 2000000
# 降低 dentry/inode 缓存占用
vm.vfs_cache_pressure = 150
EOF
sysctl -p /etc/sysctl.d/99-bigdata-memory.conf >/dev/null 2>&1 || true

# 关闭透明大页, 避免 BE/Redis 内存统计失真与延迟毛刺
for f in /sys/kernel/mm/transparent_hugepage/enabled /sys/kernel/mm/transparent_hugepage/defrag; do
  [ -w "$f" ] && echo never > "$f" 2>/dev/null
done
if [ -f /etc/rc.d/rc.local ]; then
  grep -q 'transparent_hugepage' /etc/rc.d/rc.local || cat >> /etc/rc.d/rc.local <<'EOF'
[ -w /sys/kernel/mm/transparent_hugepage/enabled ] && echo never > /sys/kernel/mm/transparent_hugepage/enabled
[ -w /sys/kernel/mm/transparent_hugepage/defrag ]  && echo never > /sys/kernel/mm/transparent_hugepage/defrag
EOF
  chmod +x /etc/rc.d/rc.local
fi

# -----------------------------------------------------------------------------
# 1. 关闭图形界面与无用服务 (释放约 500MB)
# -----------------------------------------------------------------------------
log "关闭图形界面与无用服务"
systemctl set-default multi-user.target >/dev/null 2>&1
for s in gdm gdm.service cups cups-browsed avahi-daemon avahi-daemon.socket bluetooth \
         ModemManager abrt-ccpp abrt-oops abrt-vmcore abrtd \
         postfix pcscd fprintd colord accounts-daemon; do
  systemctl disable --now "$s" >/dev/null 2>&1
done

# -----------------------------------------------------------------------------
# 2. Hadoop: 每个守护进程显式小堆
# -----------------------------------------------------------------------------
HE=/opt/module/hadoop/etc/hadoop/hadoop-env.sh
if [ -f "$HE" ]; then
  backup "$HE"
  if ! grep -q 'BEGIN BIGDATA-MEM-TUNING' "$HE"; then
    cat >> "$HE" <<'EOF'

# ===== BEGIN BIGDATA-MEM-TUNING =====
# 显式指定各守护进程堆, 防止 JVM 默认取 1/4 物理内存
COMMON_GC="-XX:+UseSerialGC -XX:+ExitOnOutOfMemoryError"
export HDFS_NAMENODE_OPTS="-Xms512m -Xmx512m ${COMMON_GC} -XX:MaxMetaspaceSize=192m -Dhadoop.security.logger=INFO,RFAS"
export HDFS_SECONDARYNAMENODE_OPTS="-Xms384m -Xmx384m ${COMMON_GC} -XX:MaxMetaspaceSize=192m -Dhadoop.security.logger=INFO,RFAS"
export HDFS_DATANODE_OPTS="-Xms256m -Xmx256m ${COMMON_GC} -XX:MaxMetaspaceSize=160m -Dhadoop.security.logger=ERROR,RFAS"
export YARN_RESOURCEMANAGER_OPTS="-Xms512m -Xmx512m ${COMMON_GC} -XX:MaxMetaspaceSize=192m"
export YARN_NODEMANAGER_OPTS="-Xms384m -Xmx384m ${COMMON_GC} -XX:MaxMetaspaceSize=192m"
export MAPRED_HISTORYSERVER_OPTS="-Xms256m -Xmx256m ${COMMON_GC} -XX:MaxMetaspaceSize=160m"
export HADOOP_CLIENT_OPTS="-Xmx256m"
# ===== END BIGDATA-MEM-TUNING =====
EOF
  fi
  log "hadoop-env.sh 已写入守护进程堆参数"
fi

# YARN: 容器总量限制, 防止单节点被 YARN 容器吃满
YS=/opt/module/hadoop/etc/hadoop/yarn-site.xml
if [ -f "$YS" ]; then
  backup "$YS"
  sed -i '/<name>yarn.nodemanager.resource.memory-mb<\/name>/{n;s#<value>[0-9]*</value>#<value>2048</value>#}' "$YS"
  sed -i '/<name>yarn.scheduler.maximum-allocation-mb<\/name>/{n;s#<value>[0-9]*</value>#<value>2048</value>#}' "$YS"
  sed -i '/<name>yarn.scheduler.minimum-allocation-mb<\/name>/{n;s#<value>[0-9]*</value>#<value>256</value>#}' "$YS"
  log "yarn-site.xml: NM 容器内存上限 2048MB / 单容器上限 2048MB"
fi

# -----------------------------------------------------------------------------
# 3. ZooKeeper: 1000m -> 256m
# -----------------------------------------------------------------------------
ZE=/opt/module/zookeeper/bin/zkEnv.sh
if [ -f "$ZE" ]; then
  backup "$ZE"
  sed -i 's/ZK_SERVER_HEAP:-1000/ZK_SERVER_HEAP:-256/' "$ZE"
  log "zkEnv.sh: ZK_SERVER_HEAP=256m"
fi

# -----------------------------------------------------------------------------
# 4. Kafka: 1G -> 512m, 并缩短日志保留
# -----------------------------------------------------------------------------
KSS=/opt/module/kafka/bin/kafka-server-start.sh
if [ -f "$KSS" ]; then
  backup "$KSS"
  sed -i 's/export KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"/export KAFKA_HEAP_OPTS="-Xms512m -Xmx512m -XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:MaxMetaspaceSize=192m"/' "$KSS"
  log "kafka-server-start.sh: KAFKA_HEAP_OPTS=512m"
fi

KSP=/opt/module/kafka/config/server.properties
if [ -f "$KSP" ]; then
  backup "$KSP"
  sed -i 's/^log.retention.hours=.*/log.retention.hours=24/' "$KSP"
  sed -i 's/^log.segment.bytes=.*/log.segment.bytes=268435456/' "$KSP"
  grep -q '^log.retention.bytes=' "$KSP" || echo 'log.retention.bytes=2147483648' >> "$KSP"
  log "server.properties: 保留 24h / 段 256MB / 单分区上限 2GB"
fi

# -----------------------------------------------------------------------------
# 5. HBase: Master 512m, RegionServer 768m, 并收紧 memstore/blockcache
# -----------------------------------------------------------------------------
HBE=/opt/module/hbase/conf/hbase-env.sh
if [ -f "$HBE" ]; then
  backup "$HBE"
  if ! grep -q 'BEGIN BIGDATA-MEM-TUNING' "$HBE"; then
    cat >> "$HBE" <<'EOF'

# ===== BEGIN BIGDATA-MEM-TUNING =====
# 注意: bin/hbase 会自己注入默认 GC(-XX:+UseG1GC 或 CMS), 这里不要再指定
# 收集器, 否则启动报 "Conflicting collector combinations"。
export HBASE_MASTER_OPTS="-Xms512m -Xmx512m -XX:+ExitOnOutOfMemoryError -XX:MaxMetaspaceSize=256m"
export HBASE_REGIONSERVER_OPTS="-Xms768m -Xmx768m -XX:MaxMetaspaceSize=256m -XX:+ExitOnOutOfMemoryError"
export HBASE_LOG_DIR=/opt/module/hbase/logs
# ===== END BIGDATA-MEM-TUNING =====
EOF
  fi
  log "hbase-env.sh: Master 512m / RegionServer 768m"
fi

HS=/opt/module/hbase/conf/hbase-site.xml
if [ -f "$HS" ]; then
  backup "$HS"
  if ! grep -q 'bigdata-mem-tuning' "$HS"; then
    grep -v '</configuration>' "$HS" > "$HS.tmp.$$"
    cat >> "$HS.tmp.$$" <<'EOF'
  <!-- bigdata-mem-tuning -->
  <property><name>hbase.regionserver.global.memstore.size</name><value>0.30</value></property>
  <property><name>hfile.block.cache.size</name><value>0.30</value></property>
  <property><name>hbase.hregion.memstore.flush.size</name><value>67108864</value></property>
  <property><name>hbase.regionserver.handler.count</name><value>10</value></property>
  <property><name>hbase.hregion.memstore.mslab.enabled</name><value>true</value></property>
</configuration>
EOF
    mv "$HS.tmp.$$" "$HS"
  fi
  log "hbase-site.xml: memstore 30% / blockcache 30% / flush 64MB / handler 10"
fi

# RegionServer 只在 hadoop103、hadoop104 上跑, 给 102 让出 ~800MB
RS=/opt/module/hbase/conf/regionservers
if [ -f "$RS" ]; then
  backup "$RS"
  printf 'hadoop103\nhadoop104\n' > "$RS"
  log "regionservers: 调整为 hadoop103, hadoop104"
fi

# -----------------------------------------------------------------------------
# 6. Flume: 128m(master) / 256m(snn)
# -----------------------------------------------------------------------------
FE=/opt/module/flume/conf/flume-env.sh
if [ -d /opt/module/flume/conf ]; then
  backup "$FE"
  if [ "$ROLE" = "snn" ]; then FHEAP=256; else FHEAP=128; fi
  cat > "$FE" <<EOF
# 内存压缩: Flume agent 堆
export JAVA_OPTS="-Xms${FHEAP}m -Xmx${FHEAP}m -XX:+UseSerialGC -XX:MaxMetaspaceSize=128m"
export JAVA_HOME=/opt/module/jdk-1.8.0
EOF
  log "flume-env.sh: JAVA_OPTS=-Xmx${FHEAP}m"
fi

# -----------------------------------------------------------------------------
# 7. Maxwell: 默认取 1/4 内存 -> 512m (写入启动脚本的 JAVA_OPTS)
# -----------------------------------------------------------------------------
MX=/home/atguigu/bin/maxwell.sh
if [ -f "$MX" ]; then
  backup "$MX"
  cat > "$MX" <<'EOF'
#!/bin/bash
export JAVA_OPTS="-Xms512m -Xmx512m -XX:+UseSerialGC -XX:MaxMetaspaceSize=256m"
export PATH=/opt/module/jdk-1.8.0/bin:$PATH
case "$1" in
  start)
    if pgrep -f 'com.zendesk.maxwell.Maxwell' >/dev/null 2>&1; then
      echo "Maxwell 已在运行"; exit 0
    fi
    nohup /opt/module/maxwell/bin/maxwell --config /opt/module/maxwell/config.properties \
      >/opt/module/maxwell/logs/console.log 2>&1 &
    echo "Maxwell 启动中..."
    ;;
  stop)
    pkill -f 'com.zendesk.maxwell.Maxwell' && echo "Maxwell 已停止"
    ;;
  status)
    pgrep -af 'com.zendesk.maxwell.Maxwell' || echo "Maxwell 未运行"
    ;;
  *)
    echo "用法: maxwell.sh {start|stop|status}"
    ;;
esac
EOF
  chmod +x "$MX"
  log "maxwell.sh: JAVA_OPTS=-Xmx512m, 并补充 start/stop/status"
fi

# start-all.sh 里调用的是 mxw.sh, 补齐软链
if [ -f /home/atguigu/bin/maxwell.sh ] && [ ! -e /home/atguigu/bin/mxw.sh ]; then
  ln -s /home/atguigu/bin/maxwell.sh /home/atguigu/bin/mxw.sh
  log "补齐 mxw.sh -> maxwell.sh 软链"
fi

# -----------------------------------------------------------------------------
# 8. Redis: 限制 maxmemory, 防止无界增长
# -----------------------------------------------------------------------------
RC=/opt/module/redis-6.0.8/redis.conf
if [ -f "$RC" ]; then
  backup "$RC"
  sed -i 's/^# *maxmemory <bytes>/maxmemory 256mb/' "$RC"
  grep -q '^maxmemory ' "$RC" || echo 'maxmemory 256mb' >> "$RC"
  grep -q '^maxmemory-policy ' "$RC" || echo 'maxmemory-policy allkeys-lru' >> "$RC"
  log "redis.conf: maxmemory=256mb, policy=allkeys-lru"
fi

# -----------------------------------------------------------------------------
# 9. Doris: FE 1024m, BE mem_limit 1.5G(102) / 2G(103,104)
# -----------------------------------------------------------------------------
FEC=/opt/module/doris/fe/conf/fe.conf
if [ -f "$FEC" ]; then
  backup "$FEC"
  sed -i '/^JAVA_OPTS=/s/-Xms[0-9]*m -Xmx[0-9]*m/-Xms1024m -Xmx1024m/' "$FEC"
  grep -q '^sys_log_level' "$FEC" || echo 'sys_log_level = INFO' >> "$FEC"
  log "fe.conf: FE 堆 1024m"
fi

BEC=/opt/module/doris/be/conf/be.conf
if [ -f "$BEC" ]; then
  backup "$BEC"
  if [ "$ROLE" = "master" ]; then BELIMIT=1.5G; else BELIMIT=2G; fi
  sed -i "s/^mem_limit *=.*/mem_limit = $BELIMIT/" "$BEC"
  grep -q '^disable_storage_page_cache' "$BEC" || echo 'disable_storage_page_cache = true' >> "$BEC"
  grep -q '^storage_page_cache_limit' "$BEC" || echo 'storage_page_cache_limit = 0' >> "$BEC"
  log "be.conf: mem_limit=$BELIMIT"
fi

# -----------------------------------------------------------------------------
# 10. MySQL: 关掉 performance_schema, 释放 ~150MB
# -----------------------------------------------------------------------------
MY=/etc/my.cnf
if [ -f "$MY" ] && grep -q '^\[mysqld\]' "$MY"; then
  backup "$MY"
  if ! grep -q 'performance_schema *=' "$MY"; then
    sed -i '/^\[mysqld\]/a performance_schema = OFF\ninnodb_buffer_pool_size = 128M\ntable_open_cache = 200\nmax_connections = 200' "$MY"
    systemctl restart mysqld >/dev/null 2>&1 && log "my.cnf: performance_schema=OFF (已重启 mysqld)"
  fi
fi

# -----------------------------------------------------------------------------
# 11. Flink: 给"跑 jar"设好默认进程内存
# -----------------------------------------------------------------------------
FC=/opt/module/flink-1.17.1/conf/flink-conf.yaml
if [ -f "$FC" ]; then
  backup "$FC"
  set_conf(){
    local k="$1" v="$2" f="$3"
    if grep -qE "^[#[:space:]]*${k}:" "$f"; then
      sed -i "s|^[#[:space:]]*${k}:.*|${k}: ${v}|" "$f"
    else
      echo "${k}: ${v}" >> "$f"
    fi
  }
  set_conf jobmanager.memory.process.size 1024m "$FC"
  set_conf taskmanager.memory.process.size 2048m "$FC"
  set_conf taskmanager.numberOfTaskSlots 2 "$FC"
  set_conf taskmanager.memory.managed.fraction 0.4 "$FC"
  log "flink-conf.yaml: JM 1024m / TM 2048m / 2 slots"
fi

echo
log "=========== 完成, 备份目录: $BACKUP ==========="
free -m
