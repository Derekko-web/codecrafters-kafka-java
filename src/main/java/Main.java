import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

public class Main {
  private static final int PORT = 9092;

  private static final short ERROR_CODE_NONE = 0;
  private static final short ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION = 3;
  private static final short ERROR_CODE_UNKNOWN_TOPIC_ID = 100;
  private static final short ERROR_CODE_UNSUPPORTED_VERSION = 35;

  private static final short API_KEY_PRODUCE = 0;
  private static final short API_KEY_FETCH = 1;
  private static final short API_KEY_API_VERSIONS = 18;
  private static final short API_KEY_DESCRIBE_TOPIC_PARTITIONS = 75;

  private static final short PRODUCE_MIN_VERSION = 0;
  private static final short PRODUCE_MAX_VERSION = 11;
  private static final short FETCH_MIN_VERSION = 0;
  private static final short FETCH_MAX_VERSION = 16;
  private static final short API_VERSIONS_MIN_VERSION = 0;
  private static final short API_VERSIONS_MAX_VERSION = 4;
  private static final short DESCRIBE_TOPIC_PARTITIONS_MIN_VERSION = 0;
  private static final short DESCRIBE_TOPIC_PARTITIONS_MAX_VERSION = 0;

  private static final short METADATA_RECORD_TOPIC = 2;
  private static final short METADATA_RECORD_PARTITION = 3;
  private static final short METADATA_RECORD_REMOVE_TOPIC = 9;

  private static final int THROTTLE_TIME_MS = 0;
  private static final byte[] ZERO_UUID = new byte[16];
  private static final HexFormat HEX_FORMAT = HexFormat.of();

  private static final String DEFAULT_METADATA_LOG_DIR = "/tmp/kraft-combined-logs";
  private static final String METADATA_PARTITION_DIR = "__cluster_metadata-0";
  private static final String METADATA_LOG_FILE = "00000000000000000000.log";

  private static final int LOG_OVERHEAD = 12;
  private static final int MAGIC_OFFSET = 16;
  private static final int ATTRIBUTES_OFFSET = 21;
  private static final int RECORDS_COUNT_OFFSET = 57;
  private static final int RECORDS_OFFSET = 61;
  private static final int CONTROL_BATCH_MASK = 0x20;
  private static final int COMPRESSION_CODEC_MASK = 0x07;
  private static final int FETCH_RESPONSE_ERROR_CODE = 0;

  public static void main(String[] args) {
    try {
      BrokerState brokerState = loadBrokerState(args);

      try (ServerSocket serverSocket = new ServerSocket()) {
        // Since the tester restarts your program quite often, setting SO_REUSEADDR
        // ensures that we don't run into 'Address already in use' errors
        serverSocket.setReuseAddress(true);
        serverSocket.bind(new InetSocketAddress(PORT));

        while (true) {
          Socket clientSocket = serverSocket.accept();
          Thread.startVirtualThread(() -> serveClient(clientSocket, brokerState));
        }
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  private static BrokerState loadBrokerState(String[] args) throws IOException {
    BrokerPaths brokerPaths = resolveBrokerPaths(args);
    ClusterMetadata clusterMetadata = new ClusterMetadata();
    Path metadataLogPath = brokerPaths.metadataLogPath;
    if (metadataLogPath != null && Files.isRegularFile(metadataLogPath)) {
      parseClusterMetadataLog(metadataLogPath, clusterMetadata);
    }
    return new BrokerState(
        clusterMetadata,
        brokerPaths.dataLogDirs,
        loadDataDirectoryIds(brokerPaths.dataLogDirs),
        loadDataDirectoriesById(brokerPaths.dataLogDirs)
    );
  }

  private static BrokerPaths resolveBrokerPaths(String[] args) throws IOException {
    if (args.length == 0) {
      Path defaultLogDir = Path.of(DEFAULT_METADATA_LOG_DIR);
      return new BrokerPaths(
          defaultLogDir.resolve(METADATA_PARTITION_DIR).resolve(METADATA_LOG_FILE),
          List.of(defaultLogDir)
      );
    }

    Path configPath = Path.of(args[0]);
    if (!Files.isRegularFile(configPath)) {
      Path defaultLogDir = Path.of(DEFAULT_METADATA_LOG_DIR);
      return new BrokerPaths(
          defaultLogDir.resolve(METADATA_PARTITION_DIR).resolve(METADATA_LOG_FILE),
          List.of(defaultLogDir)
      );
    }

    Properties properties = new Properties();
    try (var inputStream = Files.newInputStream(configPath)) {
      properties.load(inputStream);
    }

    String metadataLogDir = properties.getProperty("metadata.log.dir");
    String logDirs = properties.getProperty("log.dirs");

    List<Path> dataLogDirs = new ArrayList<>();
    if (logDirs != null && !logDirs.isBlank()) {
      for (String logDir : logDirs.split(",")) {
        String trimmedLogDir = logDir.trim();
        if (!trimmedLogDir.isEmpty()) {
          dataLogDirs.add(Path.of(trimmedLogDir));
        }
      }
    }

    if (metadataLogDir == null || metadataLogDir.isBlank()) {
      if (!dataLogDirs.isEmpty()) {
        metadataLogDir = dataLogDirs.get(0).toString();
      } else {
        metadataLogDir = DEFAULT_METADATA_LOG_DIR;
      }
    }

    if (dataLogDirs.isEmpty()) {
      dataLogDirs.add(Path.of(metadataLogDir));
    }

    Path metadataLogPath = Path.of(metadataLogDir, METADATA_PARTITION_DIR, METADATA_LOG_FILE);
    return new BrokerPaths(metadataLogPath, List.copyOf(dataLogDirs));
  }

  private static void parseClusterMetadataLog(Path metadataLogPath, ClusterMetadata clusterMetadata) throws IOException {
    ByteBuffer logBuffer = ByteBuffer.wrap(Files.readAllBytes(metadataLogPath));
    while (logBuffer.remaining() >= LOG_OVERHEAD) {
      int batchStart = logBuffer.position();
      logBuffer.getLong();
      int batchLength = logBuffer.getInt();
      int batchSize = LOG_OVERHEAD + batchLength;

      if (batchLength < RECORDS_OFFSET - LOG_OVERHEAD || batchStart + batchSize > logBuffer.limit()) {
        throw new IOException("Invalid metadata log batch size: " + batchLength);
      }

      ByteBuffer batchBuffer = logBuffer.duplicate();
      batchBuffer.position(batchStart);
      batchBuffer.limit(batchStart + batchSize);
      parseRecordBatch(batchBuffer.slice(), clusterMetadata);

      logBuffer.position(batchStart + batchSize);
    }
  }

  private static void parseRecordBatch(ByteBuffer batchBuffer, ClusterMetadata clusterMetadata) throws IOException {
    if (batchBuffer.get(MAGIC_OFFSET) != 2) {
      throw new IOException("Unsupported metadata batch magic");
    }

    short attributes = batchBuffer.getShort(ATTRIBUTES_OFFSET);
    if ((attributes & COMPRESSION_CODEC_MASK) != 0) {
      throw new IOException("Compressed metadata batches are not supported");
    }
    if ((attributes & CONTROL_BATCH_MASK) != 0) {
      return;
    }

    int recordCount = batchBuffer.getInt(RECORDS_COUNT_OFFSET);
    ByteBuffer recordsBuffer = batchBuffer.duplicate();
    recordsBuffer.position(RECORDS_OFFSET);

    for (int i = 0; i < recordCount; i++) {
      parseMetadataBatchRecord(recordsBuffer, clusterMetadata);
    }
  }

  private static void parseMetadataBatchRecord(ByteBuffer recordsBuffer, ClusterMetadata clusterMetadata) throws IOException {
    int recordBodySize = readVarInt(recordsBuffer);
    int recordBodyStart = recordsBuffer.position();

    recordsBuffer.get();
    readVarLong(recordsBuffer);
    readVarInt(recordsBuffer);

    int keySize = readVarInt(recordsBuffer);
    skipBytes(recordsBuffer, keySize);

    int valueSize = readVarInt(recordsBuffer);
    if (valueSize >= 0) {
      ByteBuffer valueBuffer = recordsBuffer.slice();
      valueBuffer.limit(valueSize);
      parseMetadataValue(valueBuffer, clusterMetadata);
      recordsBuffer.position(recordsBuffer.position() + valueSize);
    }

    int headersCount = readVarInt(recordsBuffer);
    for (int i = 0; i < headersCount; i++) {
      int headerKeySize = readVarInt(recordsBuffer);
      skipBytes(recordsBuffer, headerKeySize);
      int headerValueSize = readVarInt(recordsBuffer);
      skipBytes(recordsBuffer, headerValueSize);
    }

    int bytesRead = recordsBuffer.position() - recordBodyStart;
    if (bytesRead != recordBodySize) {
      throw new IOException("Invalid metadata record size");
    }
  }

  private static void parseMetadataValue(ByteBuffer valueBuffer, ClusterMetadata clusterMetadata) throws IOException {
    short frameVersion = readUnsignedVarIntShort(valueBuffer);
    if (frameVersion != 1) {
      throw new IOException("Unsupported metadata record frame version: " + frameVersion);
    }

    short recordType = readUnsignedVarIntShort(valueBuffer);
    short version = readUnsignedVarIntShort(valueBuffer);

    switch (recordType) {
      case METADATA_RECORD_TOPIC -> parseTopicRecord(valueBuffer, clusterMetadata);
      case METADATA_RECORD_PARTITION -> parsePartitionRecord(valueBuffer, version, clusterMetadata);
      case METADATA_RECORD_REMOVE_TOPIC -> parseRemoveTopicRecord(valueBuffer, clusterMetadata);
      default -> {
      }
    }
  }

  private static void parseTopicRecord(ByteBuffer valueBuffer, ClusterMetadata clusterMetadata) throws IOException {
    String topicName = readCompactString(valueBuffer);
    byte[] topicId = readUuid(valueBuffer);
    skipTaggedFields(valueBuffer);
    clusterMetadata.recordTopic(topicName, topicId);
  }

  private static void parsePartitionRecord(
      ByteBuffer valueBuffer,
      short version,
      ClusterMetadata clusterMetadata
  ) throws IOException {
    int partitionId = valueBuffer.getInt();
    byte[] topicId = readUuid(valueBuffer);
    int[] replicas = readCompactIntArray(valueBuffer);
    int[] isr = readCompactIntArray(valueBuffer);
    readCompactIntArray(valueBuffer);
    readCompactIntArray(valueBuffer);
    int leaderId = valueBuffer.getInt();
    int leaderEpoch = valueBuffer.getInt();
    valueBuffer.getInt();
    String[] directoryIds = new String[0];

    if (version >= 1) {
      directoryIds = readCompactUuidArrayKeys(valueBuffer);
    }

    skipTaggedFields(valueBuffer);
    clusterMetadata.recordPartition(topicId, new PartitionMetadata(partitionId, leaderId, leaderEpoch, replicas, isr, directoryIds));
  }

  private static void parseRemoveTopicRecord(ByteBuffer valueBuffer, ClusterMetadata clusterMetadata) throws IOException {
    byte[] topicId = readUuid(valueBuffer);
    skipTaggedFields(valueBuffer);
    clusterMetadata.removeTopic(topicId);
  }

  private static void serveClient(Socket clientSocket, BrokerState brokerState) {
    try (clientSocket) {
      handleClient(clientSocket, brokerState);
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  private static void handleClient(Socket clientSocket, BrokerState brokerState) throws IOException {
    DataInputStream inputStream = new DataInputStream(clientSocket.getInputStream());
    DataOutputStream outputStream = new DataOutputStream(clientSocket.getOutputStream());

    while (true) {
      Request request;
      try {
        request = readRequest(inputStream);
      } catch (EOFException ignored) {
        return;
      }

      writeResponse(outputStream, request, brokerState);
    }
  }

  private static Request readRequest(DataInputStream inputStream) throws IOException {
    int messageSize = inputStream.readInt();
    if (messageSize < Short.BYTES + Short.BYTES + Integer.BYTES) {
      throw new IOException("Invalid message size: " + messageSize);
    }

    short apiKey = inputStream.readShort();
    short apiVersion = inputStream.readShort();
    int correlationId = inputStream.readInt();
    skipNullableString(inputStream);
    skipTaggedFields(inputStream);

    List<String> topicNames = List.of();
    List<ProduceTopicRequest> produceTopics = List.of();
    int fetchSessionId = 0;
    List<FetchTopicRequest> fetchTopics = List.of();
    if (apiKey == API_KEY_PRODUCE) {
      produceTopics = readProduceRequest(inputStream, apiVersion);
    } else if (apiKey == API_KEY_FETCH) {
      FetchRequestData fetchRequestData = readFetchRequest(inputStream, apiVersion);
      fetchSessionId = fetchRequestData.sessionId;
      fetchTopics = fetchRequestData.topics;
    } else if (apiKey == API_KEY_DESCRIBE_TOPIC_PARTITIONS) {
      topicNames = readDescribeTopicNames(inputStream);
      inputStream.readInt();
      skipNullableCursor(inputStream);
      skipTaggedFields(inputStream);
    } else if (apiKey == API_KEY_API_VERSIONS) {
      readCompactString(inputStream);
      readCompactString(inputStream);
      skipTaggedFields(inputStream);
    }

    return new Request(apiKey, apiVersion, correlationId, topicNames, produceTopics, fetchSessionId, fetchTopics);
  }

  private static void writeResponse(DataOutputStream outputStream, Request request, BrokerState brokerState) throws IOException {
    if (request.apiKey == API_KEY_PRODUCE) {
      writeProduceResponse(outputStream, request.correlationId, request.produceTopics, brokerState);
      return;
    }

    if (request.apiKey == API_KEY_FETCH) {
      writeFetchResponse(outputStream, request.correlationId, request.fetchSessionId, request.fetchTopics, brokerState);
      return;
    }

    if (request.apiKey == API_KEY_DESCRIBE_TOPIC_PARTITIONS) {
      writeDescribeTopicPartitionsResponse(
          outputStream,
          request.correlationId,
          request.topicNames,
          brokerState.clusterMetadata
      );
      return;
    }

    short errorCode = getApiVersionsErrorCode(request.apiVersion);
    writeApiVersionsResponse(outputStream, request.correlationId, errorCode);
  }

  private static short getApiVersionsErrorCode(short apiVersion) {
    if (apiVersion >= API_VERSIONS_MIN_VERSION && apiVersion <= API_VERSIONS_MAX_VERSION) {
      return ERROR_CODE_NONE;
    }

    return ERROR_CODE_UNSUPPORTED_VERSION;
  }

  private static void writeApiVersionsResponse(DataOutputStream outputStream, int correlationId, short errorCode) throws IOException {
    byte[] responseBody = buildApiVersionsResponseBody(errorCode);
    outputStream.writeInt(Integer.BYTES + responseBody.length);
    outputStream.writeInt(correlationId);
    outputStream.write(responseBody);
    outputStream.flush();
  }

  private static void writeFetchResponse(
      DataOutputStream outputStream,
      int correlationId,
      int sessionId,
      List<FetchTopicRequest> fetchTopics,
      BrokerState brokerState
  ) throws IOException {
    byte[] responseBody = buildFetchResponseBody(sessionId, fetchTopics, brokerState);
    outputStream.writeInt(Integer.BYTES + 1 + responseBody.length);
    outputStream.writeInt(correlationId);
    outputStream.writeByte(0);
    outputStream.write(responseBody);
    outputStream.flush();
  }

  private static void writeProduceResponse(
      DataOutputStream outputStream,
      int correlationId,
      List<ProduceTopicRequest> produceTopics,
      BrokerState brokerState
  ) throws IOException {
    byte[] responseBody = buildProduceResponseBody(produceTopics, brokerState);
    outputStream.writeInt(Integer.BYTES + 1 + responseBody.length);
    outputStream.writeInt(correlationId);
    outputStream.writeByte(0);
    outputStream.write(responseBody);
    outputStream.flush();
  }

  private static void writeDescribeTopicPartitionsResponse(
      DataOutputStream outputStream,
      int correlationId,
      List<String> topicNames,
      ClusterMetadata clusterMetadata
  ) throws IOException {
    byte[] responseBody = buildDescribeTopicPartitionsResponseBody(topicNames, clusterMetadata);
    outputStream.writeInt(Integer.BYTES + 1 + responseBody.length);
    outputStream.writeInt(correlationId);
    outputStream.writeByte(0);
    outputStream.write(responseBody);
    outputStream.flush();
  }

  private static byte[] buildApiVersionsResponseBody(short errorCode) throws IOException {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    DataOutputStream outputStream = new DataOutputStream(buffer);

    outputStream.writeShort(errorCode);
    writeUnsignedVarInt(outputStream, 5);
    writeApiVersionEntry(outputStream, API_KEY_PRODUCE, PRODUCE_MIN_VERSION, PRODUCE_MAX_VERSION);
    writeApiVersionEntry(outputStream, API_KEY_FETCH, FETCH_MIN_VERSION, FETCH_MAX_VERSION);
    writeApiVersionEntry(outputStream, API_KEY_API_VERSIONS, API_VERSIONS_MIN_VERSION, API_VERSIONS_MAX_VERSION);
    writeApiVersionEntry(
        outputStream,
        API_KEY_DESCRIBE_TOPIC_PARTITIONS,
        DESCRIBE_TOPIC_PARTITIONS_MIN_VERSION,
        DESCRIBE_TOPIC_PARTITIONS_MAX_VERSION
    );
    outputStream.writeInt(THROTTLE_TIME_MS);
    outputStream.writeByte(0);

    outputStream.flush();
    return buffer.toByteArray();
  }

  private static byte[] buildDescribeTopicPartitionsResponseBody(
      List<String> topicNames,
      ClusterMetadata clusterMetadata
  ) throws IOException {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    DataOutputStream outputStream = new DataOutputStream(buffer);
    List<String> sortedTopicNames = new ArrayList<>(topicNames);
    sortedTopicNames.sort(String::compareTo);

    outputStream.writeInt(THROTTLE_TIME_MS);
    writeUnsignedVarInt(outputStream, sortedTopicNames.size() + 1);
    for (String topicName : sortedTopicNames) {
      TopicMetadata topicMetadata = clusterMetadata.findTopic(topicName);
      if (topicMetadata == null || topicMetadata.name == null) {
        writeUnknownTopicResponse(outputStream, topicName);
      } else {
        writeKnownTopicResponse(outputStream, topicMetadata);
      }
    }
    outputStream.writeByte(0xff);
    outputStream.writeByte(0);

    outputStream.flush();
    return buffer.toByteArray();
  }

  private static byte[] buildProduceResponseBody(List<ProduceTopicRequest> produceTopics, BrokerState brokerState) throws IOException {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    DataOutputStream outputStream = new DataOutputStream(buffer);

    writeUnsignedVarInt(outputStream, produceTopics.size() + 1);
    for (ProduceTopicRequest produceTopic : produceTopics) {
      TopicMetadata topicMetadata = brokerState.clusterMetadata.findTopic(produceTopic.topicName);
      writeCompactString(outputStream, produceTopic.topicName);
      writeUnsignedVarInt(outputStream, produceTopic.partitions.size() + 1);
      for (ProducePartitionRequest producePartition : produceTopic.partitions) {
        PartitionMetadata partitionMetadata = topicMetadata == null ? null : topicMetadata.findPartition(producePartition.partitionIndex);
        Path logSegmentPath = topicMetadata == null || partitionMetadata == null
            ? null
            : resolveProduceLogSegmentPath(brokerState, produceTopic.topicName, partitionMetadata);
        boolean validPartition = logSegmentPath != null;
        if (validPartition && producePartition.records != null) {
          persistProduceRecords(logSegmentPath, producePartition.records);
        }
        outputStream.writeInt(producePartition.partitionIndex);
        outputStream.writeShort(validPartition ? ERROR_CODE_NONE : ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION);
        outputStream.writeLong(validPartition ? 0 : -1);
        outputStream.writeLong(-1);
        outputStream.writeLong(validPartition ? 0 : -1);
        writeUnsignedVarInt(outputStream, 1);
        outputStream.writeByte(0);
        outputStream.writeByte(0);
      }
      outputStream.writeByte(0);
    }
    outputStream.writeInt(THROTTLE_TIME_MS);
    outputStream.writeByte(0);

    outputStream.flush();
    return buffer.toByteArray();
  }

  private static byte[] buildFetchResponseBody(
      int sessionId,
      List<FetchTopicRequest> fetchTopics,
      BrokerState brokerState
  ) throws IOException {
    ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    DataOutputStream outputStream = new DataOutputStream(buffer);

    outputStream.writeInt(THROTTLE_TIME_MS);
    outputStream.writeShort(FETCH_RESPONSE_ERROR_CODE);
    outputStream.writeInt(sessionId);
    writeUnsignedVarInt(outputStream, fetchTopics.size() + 1);
    for (FetchTopicRequest fetchTopic : fetchTopics) {
      TopicMetadata topicMetadata = brokerState.clusterMetadata.findTopic(fetchTopic.topicId);
      outputStream.write(fetchTopic.topicId);
      writeUnsignedVarInt(outputStream, fetchTopic.partitionIndexes.size() + 1);
      for (int partitionIndex : fetchTopic.partitionIndexes) {
        PartitionMetadata partitionMetadata = topicMetadata == null ? null : topicMetadata.findPartition(partitionIndex);
        byte[] records = topicMetadata == null || partitionMetadata == null
            ? null
            : readPartitionRecords(brokerState.dataLogDirs, topicMetadata, partitionIndex);
        writeFetchPartitionResponse(outputStream, partitionIndex, topicMetadata, partitionMetadata, records);
      }
      outputStream.writeByte(0);
    }
    outputStream.writeByte(0);

    outputStream.flush();
    return buffer.toByteArray();
  }

  private static void writeFetchPartitionResponse(
      DataOutputStream outputStream,
      int partitionIndex,
      TopicMetadata topicMetadata,
      PartitionMetadata partitionMetadata,
      byte[] records
  ) throws IOException {
    outputStream.writeInt(partitionIndex);
    if (topicMetadata == null) {
      outputStream.writeShort(ERROR_CODE_UNKNOWN_TOPIC_ID);
    } else if (partitionMetadata == null) {
      outputStream.writeShort(ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION);
    } else {
      outputStream.writeShort(ERROR_CODE_NONE);
    }
    outputStream.writeLong(0);
    outputStream.writeLong(0);
    outputStream.writeLong(0);
    outputStream.writeByte(0);
    outputStream.writeInt(-1);
    writeCompactNullableBytes(outputStream, records);
    outputStream.writeByte(0);
  }

  private static void writeUnknownTopicResponse(DataOutputStream outputStream, String topicName) throws IOException {
    outputStream.writeShort(ERROR_CODE_UNKNOWN_TOPIC_OR_PARTITION);
    writeCompactString(outputStream, topicName);
    outputStream.write(ZERO_UUID);
    outputStream.writeBoolean(false);
    writeUnsignedVarInt(outputStream, 1);
    outputStream.writeInt(0);
    outputStream.writeByte(0);
  }

  private static void writeKnownTopicResponse(DataOutputStream outputStream, TopicMetadata topicMetadata) throws IOException {
    outputStream.writeShort(ERROR_CODE_NONE);
    writeCompactString(outputStream, topicMetadata.name);
    outputStream.write(topicMetadata.topicId);
    outputStream.writeBoolean(false);
    writeUnsignedVarInt(outputStream, topicMetadata.partitions.size() + 1);
    for (PartitionMetadata partitionMetadata : topicMetadata.partitions) {
      writePartitionResponse(outputStream, partitionMetadata);
    }
    outputStream.writeInt(0);
    outputStream.writeByte(0);
  }

  private static void writePartitionResponse(DataOutputStream outputStream, PartitionMetadata partitionMetadata) throws IOException {
    outputStream.writeShort(ERROR_CODE_NONE);
    outputStream.writeInt(partitionMetadata.partitionId);
    outputStream.writeInt(partitionMetadata.leaderId);
    outputStream.writeInt(partitionMetadata.leaderEpoch);
    writeCompactIntArray(outputStream, partitionMetadata.replicas);
    writeCompactIntArray(outputStream, partitionMetadata.isr);
    writeCompactIntArray(outputStream, new int[0]);
    writeCompactIntArray(outputStream, new int[0]);
    writeCompactIntArray(outputStream, new int[0]);
    outputStream.writeByte(0);
  }

  private static void writeApiVersionEntry(
      DataOutputStream outputStream,
      short apiKey,
      short minVersion,
      short maxVersion
  ) throws IOException {
    outputStream.writeShort(apiKey);
    outputStream.writeShort(minVersion);
    outputStream.writeShort(maxVersion);
    outputStream.writeByte(0);
  }

  private static void writeCompactString(DataOutputStream outputStream, String value) throws IOException {
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    writeUnsignedVarInt(outputStream, bytes.length + 1);
    outputStream.write(bytes);
  }

  private static void writeCompactIntArray(DataOutputStream outputStream, int[] values) throws IOException {
    writeUnsignedVarInt(outputStream, values.length + 1);
    for (int value : values) {
      outputStream.writeInt(value);
    }
  }

  private static void writeCompactNullableBytes(DataOutputStream outputStream, byte[] value) throws IOException {
    if (value == null) {
      outputStream.writeByte(0);
      return;
    }

    writeUnsignedVarInt(outputStream, value.length + 1);
    outputStream.write(value);
  }

  private static byte[] readPartitionRecords(List<Path> dataLogDirs, TopicMetadata topicMetadata, int partitionIndex) throws IOException {
    if (topicMetadata.name == null) {
      return new byte[0];
    }

    String partitionDirName = topicMetadata.name + "-" + partitionIndex;
    for (Path dataLogDir : dataLogDirs) {
      Path partitionDir = dataLogDir.resolve(partitionDirName);
      Path logSegmentPath = resolvePartitionLogSegment(partitionDir);
      if (logSegmentPath != null) {
        return Files.readAllBytes(logSegmentPath);
      }
    }

    return new byte[0];
  }

  private static Set<String> loadDataDirectoryIds(List<Path> dataLogDirs) throws IOException {
    Set<String> dataDirectoryIds = new HashSet<>();
    for (Path dataLogDir : dataLogDirs) {
      String directoryId = readDirectoryId(dataLogDir);
      if (directoryId != null) {
        dataDirectoryIds.add(directoryId);
      }
    }
    return Set.copyOf(dataDirectoryIds);
  }

  private static Map<String, Path> loadDataDirectoriesById(List<Path> dataLogDirs) throws IOException {
    Map<String, Path> directoriesById = new HashMap<>();
    for (Path dataLogDir : dataLogDirs) {
      String directoryId = readDirectoryId(dataLogDir);
      if (directoryId != null) {
        directoriesById.put(directoryId, dataLogDir);
      }
    }
    return Map.copyOf(directoriesById);
  }

  private static String readDirectoryId(Path dataLogDir) throws IOException {
    Path metaPropertiesPath = dataLogDir.resolve("meta.properties");
    if (!Files.isRegularFile(metaPropertiesPath)) {
      return null;
    }

    Properties properties = new Properties();
    try (var inputStream = Files.newInputStream(metaPropertiesPath)) {
      properties.load(inputStream);
    }

    String directoryId = properties.getProperty("directory.id");
    if (directoryId == null || directoryId.isBlank()) {
      return null;
    }

    return uuidKey(decodeUuidString(directoryId.trim()));
  }

  private static Path resolvePartitionLogSegment(Path partitionDir) throws IOException {
    if (!Files.isDirectory(partitionDir)) {
      return null;
    }

    Path baseSegmentPath = partitionDir.resolve(METADATA_LOG_FILE);
    if (Files.isRegularFile(baseSegmentPath)) {
      return baseSegmentPath;
    }

    try (var paths = Files.list(partitionDir)) {
      return paths
          .filter(path -> Files.isRegularFile(path) && path.getFileName().toString().endsWith(".log"))
          .min(Comparator.comparing(path -> path.getFileName().toString()))
          .orElse(null);
    }
  }

  private static Path resolveProduceLogSegmentPath(
      BrokerState brokerState,
      String topicName,
      PartitionMetadata partitionMetadata
  ) throws IOException {
    Path logDir = partitionMetadata.resolveDataLogDir(brokerState.dataLogDirs, brokerState.dataLogDirsById);
    if (logDir == null) {
      return null;
    }

    Path partitionDir = logDir.resolve(topicName + "-" + partitionMetadata.partitionId);
    Files.createDirectories(partitionDir);
    return partitionDir.resolve(METADATA_LOG_FILE);
  }

  private static void persistProduceRecords(Path logSegmentPath, byte[] records) throws IOException {
    Files.write(logSegmentPath, records);
  }

  private static void writeUnsignedVarInt(DataOutputStream outputStream, int value) throws IOException {
    while ((value & ~0x7f) != 0) {
      outputStream.writeByte((value & 0x7f) | 0x80);
      value >>>= 7;
    }

    outputStream.writeByte(value);
  }

  private static void skipNullableString(DataInputStream inputStream) throws IOException {
    short length = inputStream.readShort();
    if (length >= 0) {
      inputStream.skipNBytes(length);
    }
  }

  private static List<String> readDescribeTopicNames(DataInputStream inputStream) throws IOException {
    int topicCount = readCompactArrayLength(inputStream);
    List<String> topicNames = new ArrayList<>(topicCount);
    for (int i = 0; i < topicCount; i++) {
      topicNames.add(readCompactString(inputStream));
      skipTaggedFields(inputStream);
    }

    return topicNames;
  }

  private static List<ProduceTopicRequest> readProduceRequest(DataInputStream inputStream, short apiVersion) throws IOException {
    skipCompactNullableString(inputStream);
    inputStream.readShort();
    inputStream.readInt();

    int topicCount = readCompactArrayLength(inputStream);
    List<ProduceTopicRequest> topics = new ArrayList<>(topicCount);
    for (int i = 0; i < topicCount; i++) {
      topics.add(readProduceTopic(inputStream, apiVersion));
    }

    skipTaggedFields(inputStream);
    return topics;
  }

  private static ProduceTopicRequest readProduceTopic(DataInputStream inputStream, short apiVersion) throws IOException {
    String topicName = readCompactString(inputStream);

    int partitionCount = readCompactArrayLength(inputStream);
    List<ProducePartitionRequest> partitions = new ArrayList<>(partitionCount);
    for (int i = 0; i < partitionCount; i++) {
      int partitionIndex = inputStream.readInt();
      byte[] records = readCompactNullableBytes(inputStream);
      skipTaggedFields(inputStream);
      partitions.add(new ProducePartitionRequest(partitionIndex, records));
    }

    skipTaggedFields(inputStream);
    return new ProduceTopicRequest(topicName, partitions);
  }

  private static FetchRequestData readFetchRequest(DataInputStream inputStream, short apiVersion) throws IOException {
    inputStream.readInt();
    inputStream.readInt();
    inputStream.readInt();
    inputStream.readByte();
    int sessionId = inputStream.readInt();
    inputStream.readInt();

    int topicCount = readCompactArrayLength(inputStream);
    List<FetchTopicRequest> topics = new ArrayList<>(topicCount);
    for (int i = 0; i < topicCount; i++) {
      topics.add(readFetchTopic(inputStream, apiVersion));
    }

    int forgottenTopicCount = readCompactArrayLength(inputStream);
    for (int i = 0; i < forgottenTopicCount; i++) {
      readForgottenFetchTopic(inputStream, apiVersion);
    }

    readCompactString(inputStream);
    skipTaggedFields(inputStream);
    return new FetchRequestData(sessionId, topics);
  }

  private static FetchTopicRequest readFetchTopic(DataInputStream inputStream, short apiVersion) throws IOException {
    byte[] topicId;
    if (apiVersion >= 13) {
      topicId = inputStream.readNBytes(16);
    } else {
      readCompactString(inputStream);
      topicId = ZERO_UUID.clone();
    }

    int partitionCount = readCompactArrayLength(inputStream);
    List<Integer> partitionIndexes = new ArrayList<>(partitionCount);
    for (int i = 0; i < partitionCount; i++) {
      partitionIndexes.add(inputStream.readInt());
      inputStream.readInt();
      inputStream.readLong();
      inputStream.readInt();
      inputStream.readLong();
      inputStream.readInt();
      skipTaggedFields(inputStream);
    }

    skipTaggedFields(inputStream);
    return new FetchTopicRequest(topicId, partitionIndexes);
  }

  private static void readForgottenFetchTopic(DataInputStream inputStream, short apiVersion) throws IOException {
    if (apiVersion >= 13) {
      inputStream.readFully(new byte[16]);
    } else {
      readCompactString(inputStream);
    }

    int partitionCount = readCompactArrayLength(inputStream);
    for (int i = 0; i < partitionCount; i++) {
      inputStream.readInt();
    }

    skipTaggedFields(inputStream);
  }

  private static String readCompactString(DataInputStream inputStream) throws IOException {
    int encodedLength = readUnsignedVarInt(inputStream);
    if (encodedLength <= 0) {
      throw new IOException("Invalid compact string length: " + encodedLength);
    }

    byte[] bytes = new byte[encodedLength - 1];
    inputStream.readFully(bytes);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static void skipCompactNullableString(DataInputStream inputStream) throws IOException {
    int encodedLength = readUnsignedVarInt(inputStream);
    if (encodedLength == 0) {
      return;
    }

    inputStream.skipNBytes(encodedLength - 1L);
  }

  private static int readCompactArrayLength(DataInputStream inputStream) throws IOException {
    int encodedLength = readUnsignedVarInt(inputStream);
    if (encodedLength <= 0) {
      throw new IOException("Invalid compact array length: " + encodedLength);
    }

    return encodedLength - 1;
  }

  private static void skipCompactNullableBytes(DataInputStream inputStream) throws IOException {
    int encodedLength = readUnsignedVarInt(inputStream);
    if (encodedLength == 0) {
      return;
    }

    inputStream.skipNBytes(encodedLength - 1L);
  }

  private static byte[] readCompactNullableBytes(DataInputStream inputStream) throws IOException {
    int encodedLength = readUnsignedVarInt(inputStream);
    if (encodedLength == 0) {
      return null;
    }

    byte[] bytes = inputStream.readNBytes(encodedLength - 1);
    if (bytes.length != encodedLength - 1) {
      throw new EOFException("Unexpected end of stream while reading compact nullable bytes");
    }
    return bytes;
  }

  private static void skipNullableCursor(DataInputStream inputStream) throws IOException {
    int cursorMarker = inputStream.readUnsignedByte();
    if (cursorMarker != 0xff) {
      throw new IOException("Unsupported non-null cursor");
    }
  }

  private static void skipTaggedFields(DataInputStream inputStream) throws IOException {
    int taggedFieldCount = readUnsignedVarInt(inputStream);
    for (int i = 0; i < taggedFieldCount; i++) {
      readUnsignedVarInt(inputStream);
      int fieldSize = readUnsignedVarInt(inputStream);
      inputStream.skipNBytes(fieldSize);
    }
  }

  private static int readUnsignedVarInt(DataInputStream inputStream) throws IOException {
    int value = 0;
    int shift = 0;

    while (true) {
      int nextByte = inputStream.readUnsignedByte();
      value |= (nextByte & 0x7f) << shift;
      if ((nextByte & 0x80) == 0) {
        return value;
      }

      shift += 7;
      if (shift > 28) {
        throw new IOException("Invalid unsigned varint");
      }
    }
  }

  private static String readCompactString(ByteBuffer buffer) throws IOException {
    int encodedLength = readCompactArrayLength(buffer);
    byte[] bytes = new byte[encodedLength];
    buffer.get(bytes);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static int readCompactArrayLength(ByteBuffer buffer) throws IOException {
    int encodedLength = readUnsignedVarInt(buffer);
    if (encodedLength <= 0) {
      throw new IOException("Invalid compact array length: " + encodedLength);
    }

    return encodedLength - 1;
  }

  private static int[] readCompactIntArray(ByteBuffer buffer) throws IOException {
    int length = readCompactArrayLength(buffer);
    int[] values = new int[length];
    for (int i = 0; i < length; i++) {
      values[i] = buffer.getInt();
    }
    return values;
  }

  private static String[] readCompactUuidArrayKeys(ByteBuffer buffer) throws IOException {
    int length = readCompactArrayLength(buffer);
    String[] values = new String[length];
    for (int i = 0; i < length; i++) {
      values[i] = uuidKey(readUuid(buffer));
    }
    return values;
  }

  private static byte[] readUuid(ByteBuffer buffer) {
    byte[] uuid = new byte[16];
    buffer.get(uuid);
    return uuid;
  }

  private static byte[] decodeUuidString(String value) {
    try {
      return Base64.getUrlDecoder().decode(value);
    } catch (IllegalArgumentException ignored) {
      java.util.UUID uuid = java.util.UUID.fromString(value);
      ByteBuffer buffer = ByteBuffer.allocate(16);
      buffer.putLong(uuid.getMostSignificantBits());
      buffer.putLong(uuid.getLeastSignificantBits());
      return buffer.array();
    }
  }

  private static void skipTaggedFields(ByteBuffer buffer) throws IOException {
    int taggedFieldCount = readUnsignedVarInt(buffer);
    for (int i = 0; i < taggedFieldCount; i++) {
      readUnsignedVarInt(buffer);
      int fieldSize = readUnsignedVarInt(buffer);
      skipBytes(buffer, fieldSize);
    }
  }

  private static short readUnsignedVarIntShort(ByteBuffer buffer) throws IOException {
    int value = readUnsignedVarInt(buffer);
    if (value > Short.MAX_VALUE) {
      throw new IOException("Unsigned varint is too large for a short: " + value);
    }
    return (short) value;
  }

  private static int readUnsignedVarInt(ByteBuffer buffer) throws IOException {
    int value = 0;
    int shift = 0;

    while (true) {
      if (!buffer.hasRemaining()) {
        throw new IOException("Unexpected end of buffer while reading unsigned varint");
      }

      int nextByte = buffer.get() & 0xff;
      value |= (nextByte & 0x7f) << shift;
      if ((nextByte & 0x80) == 0) {
        return value;
      }

      shift += 7;
      if (shift > 28) {
        throw new IOException("Invalid unsigned varint");
      }
    }
  }

  private static int readVarInt(ByteBuffer buffer) throws IOException {
    int value = readUnsignedVarInt(buffer);
    return (value >>> 1) ^ -(value & 1);
  }

  private static long readVarLong(ByteBuffer buffer) throws IOException {
    long value = 0;
    int shift = 0;

    while (true) {
      if (!buffer.hasRemaining()) {
        throw new IOException("Unexpected end of buffer while reading varlong");
      }

      long nextByte = buffer.get() & 0xffL;
      value |= (nextByte & 0x7fL) << shift;
      if ((nextByte & 0x80L) == 0) {
        return (value >>> 1) ^ -(value & 1);
      }

      shift += 7;
      if (shift > 63) {
        throw new IOException("Invalid varlong");
      }
    }
  }

  private static void skipBytes(ByteBuffer buffer, int length) throws IOException {
    if (length < 0) {
      return;
    }
    if (buffer.remaining() < length) {
      throw new IOException("Unexpected end of buffer while skipping bytes");
    }
    buffer.position(buffer.position() + length);
  }

  private static String uuidKey(byte[] uuid) {
    return HEX_FORMAT.formatHex(uuid);
  }

  private static final class ClusterMetadata {
    private final Map<String, TopicMetadata> topicsByName = new HashMap<>();
    private final Map<String, TopicMetadata> topicsById = new HashMap<>();

    private TopicMetadata findTopic(String topicName) {
      return topicsByName.get(topicName);
    }

    private TopicMetadata findTopic(byte[] topicId) {
      return topicsById.get(uuidKey(topicId));
    }

    private void recordTopic(String topicName, byte[] topicId) {
      String topicIdKey = uuidKey(topicId);
      TopicMetadata topicMetadata = topicsById.computeIfAbsent(topicIdKey, ignored -> new TopicMetadata(topicId.clone()));
      if (topicMetadata.name != null && !topicMetadata.name.equals(topicName)) {
        topicsByName.remove(topicMetadata.name);
      }
      topicMetadata.name = topicName;
      topicsByName.put(topicName, topicMetadata);
    }

    private void recordPartition(byte[] topicId, PartitionMetadata partitionMetadata) {
      String topicIdKey = uuidKey(topicId);
      TopicMetadata topicMetadata = topicsById.computeIfAbsent(topicIdKey, ignored -> new TopicMetadata(topicId.clone()));
      topicMetadata.upsertPartition(partitionMetadata);
    }

    private void removeTopic(byte[] topicId) {
      TopicMetadata topicMetadata = topicsById.remove(uuidKey(topicId));
      if (topicMetadata != null && topicMetadata.name != null) {
        topicsByName.remove(topicMetadata.name);
      }
    }
  }

  private static final class TopicMetadata {
    private final byte[] topicId;
    private final List<PartitionMetadata> partitions = new ArrayList<>();
    private String name;

    private TopicMetadata(byte[] topicId) {
      this.topicId = topicId;
    }

    private void upsertPartition(PartitionMetadata partitionMetadata) {
      for (int i = 0; i < partitions.size(); i++) {
        if (partitions.get(i).partitionId == partitionMetadata.partitionId) {
          partitions.set(i, partitionMetadata);
          partitions.sort(Comparator.comparingInt(partition -> partition.partitionId));
          return;
        }
      }

      partitions.add(partitionMetadata);
      partitions.sort(Comparator.comparingInt(partition -> partition.partitionId));
    }

    private PartitionMetadata findPartition(int partitionId) {
      for (PartitionMetadata partition : partitions) {
        if (partition.partitionId == partitionId) {
          return partition;
        }
      }
      return null;
    }
  }

  private static final class PartitionMetadata {
    private final int partitionId;
    private final int leaderId;
    private final int leaderEpoch;
    private final int[] replicas;
    private final int[] isr;
    private final String[] directoryIds;

    private PartitionMetadata(
        int partitionId,
        int leaderId,
        int leaderEpoch,
        int[] replicas,
        int[] isr,
        String[] directoryIds
    ) {
      this.partitionId = partitionId;
      this.leaderId = leaderId;
      this.leaderEpoch = leaderEpoch;
      this.replicas = replicas.clone();
      this.isr = isr.clone();
      this.directoryIds = directoryIds.clone();
    }

    private boolean matchesLogDirectory(Set<String> brokerDirectoryIds) {
      if (directoryIds.length == 0 || brokerDirectoryIds.isEmpty()) {
        return true;
      }

      for (String directoryId : directoryIds) {
        if (brokerDirectoryIds.contains(directoryId)) {
          return true;
        }
      }

      return false;
    }

    private Path resolveDataLogDir(List<Path> dataLogDirs, Map<String, Path> dataLogDirsById) {
      if (directoryIds.length == 0) {
        return dataLogDirs.isEmpty() ? null : dataLogDirs.get(0);
      }

      for (String directoryId : directoryIds) {
        Path dataLogDir = dataLogDirsById.get(directoryId);
        if (dataLogDir != null) {
          return dataLogDir;
        }
      }

      return null;
    }
  }

  private record Request(
      short apiKey,
      short apiVersion,
      int correlationId,
      List<String> topicNames,
      List<ProduceTopicRequest> produceTopics,
      int fetchSessionId,
      List<FetchTopicRequest> fetchTopics
  ) {}

  private record ProduceTopicRequest(String topicName, List<ProducePartitionRequest> partitions) {}

  private record ProducePartitionRequest(int partitionIndex, byte[] records) {}

  private record FetchRequestData(int sessionId, List<FetchTopicRequest> topics) {}

  private record FetchTopicRequest(byte[] topicId, List<Integer> partitionIndexes) {}

  private record BrokerPaths(Path metadataLogPath, List<Path> dataLogDirs) {}

  private record BrokerState(
      ClusterMetadata clusterMetadata,
      List<Path> dataLogDirs,
      Set<String> dataLogDirectoryIds,
      Map<String, Path> dataLogDirsById
  ) {}
}
