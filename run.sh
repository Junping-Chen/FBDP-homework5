#!/bin/bash

# 股票情感分析MapReduce作业运行脚本
# 作者：[Your Name]
# 日期：2025-10-29

# 脚本说明：
# 本脚本用于在Hadoop环境中运行股票情感分析MapReduce程序
# 会自动复制数据文件到Docker容器，编译代码，并执行MapReduce任务

echo "====================================="
echo "股票情感分析MapReduce作业执行脚本"
echo "====================================="

# 配置变量
CONTAINER_NAME="h01"
LOCAL_PROJECT_DIR="/Users/junpingchen/Documents/金融大数据处理技术/作业五"
HADOOP_INPUT_DIR="/usr/local/hadoop/input"
HADOOP_OUTPUT_DIR="/usr/local/hadoop/output"
JAR_NAME="stock-sentiment-analysis-1.0-SNAPSHOT.jar"

# 步骤1：编译项目
echo ""
echo "[步骤 1/6] 编译Maven项目..."
cd "$LOCAL_PROJECT_DIR"
mvn clean package -DskipTests

if [ $? -ne 0 ]; then
    echo "错误：Maven编译失败！"
    exit 1
fi

echo "编译成功！"

# 步骤2：复制数据文件到Docker容器
echo ""
echo "[步骤 2/6] 复制数据文件到Docker容器..."

# 复制CSV数据文件
docker cp "$LOCAL_PROJECT_DIR/stock_data.csv" $CONTAINER_NAME:$HADOOP_INPUT_DIR/
if [ $? -ne 0 ]; then
    echo "错误：复制stock_data.csv失败！"
    exit 1
fi

# 复制停词文件
docker cp "$LOCAL_PROJECT_DIR/stop-word-list.txt" $CONTAINER_NAME:$HADOOP_INPUT_DIR/
if [ $? -ne 0 ]; then
    echo "错误：复制stop-word-list.txt失败！"
    exit 1
fi

echo "数据文件复制成功！"

# 步骤3：复制JAR文件到Docker容器
echo ""
echo "[步骤 3/6] 复制JAR文件到Docker容器..."
docker cp "$LOCAL_PROJECT_DIR/target/$JAR_NAME" $CONTAINER_NAME:/root/
if [ $? -ne 0 ]; then
    echo "错误：复制JAR文件失败！"
    exit 1
fi

echo "JAR文件复制成功！"

# 步骤4：清理HDFS上的旧输出目录
echo ""
echo "[步骤 4/6] 清理HDFS上的旧输出目录..."
docker exec $CONTAINER_NAME bash -c "/usr/local/hadoop/bin/hadoop fs -rm -r $HADOOP_OUTPUT_DIR 2>/dev/null || true"
echo "清理完成！"

# 步骤5：执行MapReduce任务
echo ""
echo "[步骤 5/6] 执行MapReduce任务..."
echo "命令: /usr/local/hadoop/bin/hadoop jar $JAR_NAME $HADOOP_INPUT_DIR/stock_data.csv $HADOOP_INPUT_DIR/stop-word-list.txt $HADOOP_OUTPUT_DIR"
echo ""

# 确保输入文件已在HDFS
docker exec $CONTAINER_NAME bash -c "/usr/local/hadoop/bin/hadoop fs -mkdir -p $HADOOP_INPUT_DIR && \
  /usr/local/hadoop/bin/hadoop fs -put -f $HADOOP_INPUT_DIR/stock_data.csv $HADOOP_INPUT_DIR/ && \
  /usr/local/hadoop/bin/hadoop fs -put -f $HADOOP_INPUT_DIR/stop-word-list.txt $HADOOP_INPUT_DIR/"

# 执行任务
docker exec $CONTAINER_NAME bash -c "cd /root && /usr/local/hadoop/bin/hadoop jar $JAR_NAME $HADOOP_INPUT_DIR/stock_data.csv $HADOOP_INPUT_DIR/stop-word-list.txt $HADOOP_OUTPUT_DIR"

if [ $? -ne 0 ]; then
    echo "错误：MapReduce任务执行失败！"
    exit 1
fi

echo ""
echo "MapReduce任务执行成功！"

# 步骤6：查看和复制结果
echo ""
echo "[步骤 6/6] 获取结果文件..."

# 创建本地输出目录
mkdir -p "$LOCAL_PROJECT_DIR/output"

# 列出输出文件
echo ""
echo "HDFS输出文件列表："
docker exec $CONTAINER_NAME bash -c "/usr/local/hadoop/bin/hadoop fs -ls $HADOOP_OUTPUT_DIR"

# 统计每个part文件行数（便于快速验证各100行）
echo ""
echo "统计HDFS结果行数："
docker exec $CONTAINER_NAME bash -c "/usr/local/hadoop/bin/hadoop fs -test -e $HADOOP_OUTPUT_DIR/part-r-00000 && \
  /usr/bin/env bash -c '/usr/local/hadoop/bin/hadoop fs -cat $HADOOP_OUTPUT_DIR/part-r-00000 | wc -l' || echo 'part-r-00000 不存在'"
docker exec $CONTAINER_NAME bash -c "/usr/local/hadoop/bin/hadoop fs -test -e $HADOOP_OUTPUT_DIR/part-r-00001 && \
  /usr/bin/env bash -c '/usr/local/hadoop/bin/hadoop fs -cat $HADOOP_OUTPUT_DIR/part-r-00001 | wc -l' || echo 'part-r-00001 不存在'"

# 复制结果文件到本地
echo ""
echo "复制结果文件到本地..."
docker exec $CONTAINER_NAME bash -c "/usr/local/hadoop/bin/hadoop fs -get -f $HADOOP_OUTPUT_DIR/part-r-00000 /tmp/part-r-00000"
docker cp $CONTAINER_NAME:/tmp/part-r-00000 "$LOCAL_PROJECT_DIR/output/"

docker exec $CONTAINER_NAME bash -c "/usr/local/hadoop/bin/hadoop fs -get -f $HADOOP_OUTPUT_DIR/part-r-00001 /tmp/part-r-00001 || true"
docker cp $CONTAINER_NAME:/tmp/part-r-00001 "$LOCAL_PROJECT_DIR/output/"

# 本地统计行数
echo ""
echo "本地结果行数："
wc -l "$LOCAL_PROJECT_DIR/output/part-r-00000" 2>/dev/null || true
wc -l "$LOCAL_PROJECT_DIR/output/part-r-00001" 2>/dev/null || true

echo ""
echo "====================================="
echo "任务完成！"
echo "====================================="
echo ""
echo "结果文件位置："
echo "  本地: $LOCAL_PROJECT_DIR/output/"
echo "  - part-r-00000 (negative情感的Top 100单词)"
echo "  - part-r-00001 (positive情感的Top 100单词)"
echo ""
echo "查看结果："
echo "  cat $LOCAL_PROJECT_DIR/output/part-r-00000 | head -20"
echo "  cat $LOCAL_PROJECT_DIR/output/part-r-00001 | head -20"
echo ""


