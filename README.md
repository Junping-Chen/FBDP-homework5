# 股票情感分析 - MapReduce词频统计

## 项目简介

本项目使用Hadoop MapReduce对股票新闻数据集进行情感分析，统计正面和负面新闻标题中出现的高频单词。项目实现了对CSV格式数据的解析、停词过滤、词频统计，并按情感分类输出Top 100高频词。

## 功能特性

- ✅ 解析CSV格式的股票新闻数据
- ✅ 情感分类（正面/负面）
- ✅ 文本预处理（忽略大小写、标点符号、数字）
- ✅ 停词过滤
- ✅ 词频统计与排序
- ✅ 输出每个情感类别的Top 100高频词

## 项目结构

```
作业五/
├── src/
│   └── main/
│       └── java/
│           └── com/
│               └── stockanalysis/
│                   ├── StockSentimentAnalysis.java    # 主驱动程序
│                   ├── SentimentWordMapper.java       # Mapper类
│                   └── TopWordsReducer.java           # Reducer类
├── target/
│   └── stock-sentiment-analysis-1.0-SNAPSHOT.jar     # 编译后的JAR文件
├── output/
│   ├── part-r-00000                                  # negative情感结果
│   └── part-r-00001                                  # positive情感结果
├── stock_data.csv                                    # 数据集
├── stop-word-list.txt                                # 停词列表
├── pom.xml                                           # Maven配置
├── run.sh                                            # 自动化运行脚本
├── .gitignore                                        # Git忽略文件
└── README.md                                         # 项目说明文档
```

## 设计思路

### MapReduce程序架构

本项目采用**单个MapReduce任务**完成所有处理，设计如下：

#### 1. Mapper阶段 (SentimentWordMapper)

**输入**：CSV格式的文本行
```
"Kickers on my watchlist XIDE TIT SOQ PNK CPW BPZ AJ...",1
```

**处理流程**：
1. 解析CSV行，提取文本和情感标签
2. 将情感标签转换：`1` → `positive`，`-1` → `negative`
3. 文本预处理：
   - 转换为小写
   - 移除标点符号（正则表达式：`[^a-z0-9\\s]`）
   - 移除数字（正则表达式：`\\d+`）
   - 分割单词
4. 过滤：
   - 过滤停词（从分布式缓存加载停词列表）
   - 过滤长度≤1的单词
   - 过滤空字符串

**输出**：`Key: sentiment (Text)`, `Value: word (Text)`

**示例**：
```
positive    stock
positive    market
negative    loss
```

#### 2. Shuffle & Sort阶段

Hadoop框架自动将相同Key（sentiment）的数据发送到同一个Reducer。

由于设置了`setNumReduceTasks(2)`，positive和negative会被分配到不同的Reducer实例。

#### 3. Reducer阶段 (TopWordsReducer)

**输入**：`Key: sentiment`, `Value: Iterable<word>`

**处理流程**：
1. **词频统计**：遍历所有单词，使用HashMap统计每个单词的出现次数
   ```java
   Map<String, Integer> wordCountMap = new HashMap<>();
   wordCountMap.put(word, count + 1);
   ```

2. **排序**：使用TreeMap按词频降序排序
   ```java
   TreeMap<Integer, List<String>> sortedWords = 
       new TreeMap<>(Collections.reverseOrder());
   ```

3. **选择Top 100**：遍历排序后的结果，输出前100个单词
   - 同频次的单词按字母顺序排序
   - 确保每个情感类别恰好输出100个单词（如果有）

**输出**：`Key: word (Text)`, `Value: count (IntWritable)`

**示例**：
```
stock    245
market   198
long     156
```

### 伪代码

```
// ========== Mapper ==========
function map(line):
    if line is header or empty:
        return
    
    (text, sentiment) = parse_csv_line(line)
    if sentiment not in {1, -1}:
        return
    
    sentiment_label = "positive" if sentiment == 1 else "negative"
    
    // 文本预处理
    text = to_lowercase(text)
    text = remove_punctuation(text)
    text = remove_digits(text)
    words = split_by_whitespace(text)
    
    // 输出有效单词
    for each word in words:
        if word not in stopwords and length(word) > 1:
            emit(sentiment_label, word)

// ========== Reducer ==========
function reduce(sentiment, iterable<words>):
    // 1. 统计词频
    word_count = new HashMap()
    for each word in words:
        word_count[word] = word_count[word] + 1
    
    // 2. 按频次降序排序
    sorted_words = sort_by_count_descending(word_count)
    
    // 3. 输出Top 100
    count = 0
    for each (word, freq) in sorted_words:
        if count >= 100:
            break
        emit(word, freq)
        count = count + 1
```

## 技术要点

### 1. CSV解析
处理引号包裹的文本内容，避免逗号分隔符错误：
```java
int lastComma = line.lastIndexOf(',');
String text = line.substring(0, lastComma);
String sentiment = line.substring(lastComma + 1);
```

### 2. 分布式缓存
使用Hadoop分布式缓存加载停词文件，避免每个Map任务重复读取：
```java
job.addCacheFile(new URI(stopwordsPath + "#stopwords"));
// 在Mapper的setup()中读取
BufferedReader reader = new BufferedReader(new FileReader("./stopwords"));
```

### 3. 数据分区
设置2个Reducer任务，利用Hadoop默认的HashPartitioner：
```java
job.setNumReduceTasks(2);
```
- `positive` 和 `negative` 会自动分配到不同的Reducer
- 输出文件：`part-r-00000` 和 `part-r-00001`

### 4. 内存优化
在Reducer中收集所有单词进行排序，需要考虑内存使用：
- 使用HashMap统计词频（空间复杂度：O(n)，n为不重复单词数）
- 使用TreeMap排序（时间复杂度：O(n log n)）
- 只输出Top 100，减少输出数据量

## 环境要求

- Java 1.8+
- Maven 3.6+
- Hadoop 3.x
- Docker（用于Hadoop伪分布式环境）

## 使用方法

### 方法一：使用自动化脚本（推荐）

1. **给脚本添加执行权限**：
   ```bash
   chmod +x run.sh
   ```

2. **运行脚本**：
   ```bash
   ./run.sh
   ```

脚本会自动完成以下步骤：
- 编译Maven项目
- 复制数据文件到Docker容器
- 执行MapReduce任务
- 下载结果文件到本地`output/`目录

### 方法二：手动执行

#### 步骤1：编译项目
```bash
mvn clean package
```

#### 步骤2：复制文件到Docker容器
```bash
docker cp stock_data.csv h01:/usr/local/hadoop/input/
docker cp stop-word-list.txt h01:/usr/local/hadoop/input/
docker cp target/stock-sentiment-analysis-1.0-SNAPSHOT.jar h01:/root/
```

#### 步骤3：在Docker容器中执行
```bash
docker exec -it h01 bash
cd /root
hadoop jar stock-sentiment-analysis-1.0-SNAPSHOT.jar \
    /usr/local/hadoop/input/stock_data.csv \
    /usr/local/hadoop/input/stop-word-list.txt \
    /usr/local/hadoop/output
```

#### 步骤4：查看结果
```bash
# 在容器内查看
hadoop fs -cat /usr/local/hadoop/output/part-r-00000 | head -20
hadoop fs -cat /usr/local/hadoop/output/part-r-00001 | head -20

# 复制到本地
hadoop fs -get /usr/local/hadoop/output ./
```

## 输出格式

输出文件采用TAB分隔格式：`<单词>\t<次数>`

**part-r-00000** (negative情感的Top 100单词)：
```
stock    245
market   198
short    156
...
```

**part-r-00001** (positive情感的Top 100单词)：
```
breakout    312
long        289
setup       256
...
```

## 运行结果示例

### MapReduce任务日志
```
25/10/29 19:54:15 INFO mapreduce.Job: Running job: job_1730230433845_0001
25/10/29 19:54:25 INFO mapreduce.Job:  map 0% reduce 0%
25/10/29 19:54:35 INFO mapreduce.Job:  map 100% reduce 0%
25/10/29 19:54:45 INFO mapreduce.Job:  map 100% reduce 100%
25/10/29 19:54:46 INFO mapreduce.Job: Job job_1730230433845_0001 completed successfully
```

### Hadoop Web UI截图
（此处应添加运行成功的Web界面截图）

## 性能分析

### 优点
- ✅ 单个MapReduce任务，逻辑清晰，易于维护
- ✅ 使用分布式缓存优化停词加载
- ✅ Reducer端统计和排序，充分利用MapReduce框架
- ✅ 内存使用合理，可处理大规模数据集

### 可能的改进

1. **两阶段MapReduce**：
   - Job 1: 词频统计
   - Job 2: Top N选择和排序
   - 优点：更好的可扩展性，减少单个Reducer的内存压力
   - 缺点：增加I/O开销

2. **Combiner优化**：
   - 在Map端进行预聚合
   - 减少网络传输数据量
   
3. **自定义Partitioner**：
   - 确保数据均衡分配
   - 避免数据倾斜问题

4. **使用HBase存储结果**：
   - 支持实时查询
   - 更好的数据管理

## 常见问题

### Q1: 为什么输出有两个文件？
A: 因为设置了2个Reducer任务（`setNumReduceTasks(2)`），Hadoop为每个Reducer生成一个输出文件。`part-r-00000`对应negative，`part-r-00001`对应positive。

### Q2: 如何确保正好输出100个单词？
A: 在Reducer中使用计数器，当输出到100个单词时使用`break outerLoop`跳出循环。

### Q3: 如果数据量很大，Reducer会内存溢出吗？
A: 当前设计在Reducer中收集所有单词统计，如果不重复单词数量极大（如百万级），可能会有内存压力。建议采用两阶段MapReduce或调大Reducer内存。

## 作者

- 姓名：陈俊萍
- 日期：2025-10-29

## 许可证

本项目仅用于学术学习目的。


