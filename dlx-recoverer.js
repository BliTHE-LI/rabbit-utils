const amqp = require('amqplib');

class DLXRecoverer {
  constructor(connectionString) {
    this.connectionString = connectionString || 'amqp://localhost';
    this.connection = null;
    this.channel = null;
  }

  /**
   * 连接到 RabbitMQ
   */
  async connect() {
    try {
      this.connection = await amqp.connect(this.connectionString);
      this.channel = await this.connection.createChannel();
      console.log('✅ 成功连接到 RabbitMQ');
    } catch (error) {
      console.error('❌ 连接 RabbitMQ 失败:', error);
      throw error;
    }
  }

  /**
   * 恢复死信队列中的消息到原始队列
   * @param {Object} options 配置选项
   * @param {string} options.dlxQueue 死信队列名称
   * @param {string} options.originalExchange 原始交换机名称
   * @param {string} options.originalRoutingKey 原始路由键
   * @param {number} options.prefetch 预取数量，默认 10
   * @param {boolean} options.removeDeathHeaders 是否移除死信头，默认 true
   * @param {boolean} options.dlxDurable 死信队列是否持久化，默认 true
   */
  async recoverMessages(options) {
    const {
      dlxQueue,
      originalExchange,
      originalRoutingKey,
      prefetch = 10,
      removeDeathHeaders = true,
      dlxDurable = true
    } = options;

    if (!this.channel) {
      await this.connect();
    }

    // 设置预取数量，控制并发处理的消息数
    await this.channel.prefetch(prefetch);
    console.log(`🎯 预取数量设置为: ${prefetch}`);

    // 断言死信队列存在
    await this.channel.assertQueue(dlxQueue, { durable: dlxDurable });
    console.log(`📨 开始监听死信队列: ${dlxQueue}`);

    // 消费死信队列中的消息
    this.channel.consume(dlxQueue, async (msg) => {
      if (msg !== null) {
        try {
          await this.processMessage(msg, {
            originalExchange,
            originalRoutingKey,
            removeDeathHeaders
          });

          // 确认消息已处理
          this.channel.ack(msg);
          console.log('✅ 消息处理完成并已确认');
        } catch (error) {
          console.error('❌ 处理消息时发生错误:', error);
          // 拒绝消息并重新入队（根据需求决定）
          this.channel.nack(msg, false, true); // 重新入队
        }
      }
    }, {
      noAck: false // 手动确认模式
    });
  }

  /**
   * 处理单条消息
   */
  async processMessage(msg, options) {
    const { originalExchange, originalRoutingKey, removeDeathHeaders } = options;
    const content = msg.content.toString();
    const properties = this.processMessageProperties(msg.properties, removeDeathHeaders);

    console.log('🔍 从死信队列收到消息:');
    console.log('   内容:', content);
    console.log('   属性:', JSON.stringify(properties, null, 2));

    // 分析死信原因
    this.analyzeDeathReason(msg.properties);

    // 重新发布到原始队列
    await this.channel.publish(
      originalExchange,
      originalRoutingKey,
      Buffer.from(content),
      properties
    );

    console.log(`📤 消息已重新发布到交换机: ${originalExchange}, 路由键: ${originalRoutingKey}`);
  }

  /**
   * 处理消息属性，移除死信相关的头信息
   */
  processMessageProperties(originalProperties, removeDeathHeaders) {
    const properties = { ...originalProperties };

    // 深拷贝 headers
    properties.headers = originalProperties.headers ?
      JSON.parse(JSON.stringify(originalProperties.headers)) : {};

    if (removeDeathHeaders && properties.headers) {
      // 移除死信相关的头信息，防止循环死信
      if (properties.headers['x-death']) {
        console.log('🗑️ 移除 x-death 头信息，防止循环死信');
        delete properties.headers['x-death'];
      }

      // 可选：添加重试计数
      if (!properties.headers['retry-count']) {
        properties.headers['retry-count'] = 1;
      } else {
        properties.headers['retry-count']++;
      }

      console.log(`🔄 当前重试次数: ${properties.headers['retry-count']}`);
    }

    return properties;
  }

  /**
   * 分析消息成为死信的原因
   */
  analyzeDeathReason(properties) {
    if (properties.headers && properties.headers['x-death']) {
      const deathInfo = properties.headers['x-death'];
      console.log('📊 死信原因分析:');

      deathInfo.forEach((death, index) => {
        console.log(`   ${index + 1}. 队列: ${death.queue}`);
        console.log(`      原因: ${death.reason}`);
        console.log(`      时间: ${new Date(death.time * 1000).toLocaleString()}`);
        if (death['original-expiration']) {
          console.log(`      原始过期时间: ${death['original-expiration']}ms`);
        }
        if (death['max-len']) {
          console.log(`      队列最大长度: ${death['max-len']}`);
        }
      });
    } else {
      console.log('📊 未找到明确的死信原因信息');
    }
  }

  /**
   * 关闭连接
   */
  async close() {
    if (this.channel) {
      await this.channel.close();
    }
    if (this.connection) {
      await this.connection.close();
    }
    console.log('🔌 连接已关闭');
  }
}

// 使用示例
async function main() {
  const recoverer = new DLXRecoverer('amqp://admin:Xinna2023_rabbit@10.0.0.77:5672');

  try {
    await recoverer.connect();

    // 配置恢复参数
    const options = {
      // 死信队列名称
      dlxQueue: 'zhuli_datahub_server_dlx',

      // 死信队列是否持久化
      dlxDurable: false,

      // 原始交换机名称
      originalExchange: 'zhuli_datahub_exchange',

      // 原始路由键
      originalRoutingKey: 'zhuli_datahub_server',

      // 每次处理5条消息
      prefetch: 5,

      // 移除死信头防止循环
      removeDeathHeaders: true
    };

    console.log('🚀 启动死信队列恢复程序...');
    console.log('按 Ctrl+C 停止程序');

    await recoverer.recoverMessages(options);

    // 保持程序运行
    process.stdin.resume();
  } catch (error) {
    console.error('💥 程序运行出错:', error);
    await recoverer.close();
    process.exit(1);
  }
}

// 优雅关闭
process.on('SIGINT', async () => {
  console.log('\n👋 收到停止信号，正在关闭程序...');
  // 在实际应用中，你可能需要在这里保存状态或清理资源
  process.exit(0);
});

// 如果直接运行此文件
if (require.main === module) {
  main();
}

module.exports = DLXRecoverer;