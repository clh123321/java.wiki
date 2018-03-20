package com.example.demo.mq;

import com.rabbitmq.client.*;

import org.springframework.scheduling.annotation.Scheduled;

import org.springframework.stereotype.Component;

import java.io.IOException;

import java.util.Date;

import java.util.concurrent.ExecutorService;

import java.util.concurrent.Executors;

/**
 * @author: caolh
 * @description: MqTest
 * @date: 2018/3/15 16:15
 */

@Component
public class MqTest {
    //创建连接工厂

    private static ConnectionFactory factory = null;
    //创建一个新的连接

    private static Connection connection = null;
    //创建一个通道

    private static Channel channel = null;

    private static Channel createChannel() throws Exception {
        System.out.println(new Date());
        //创建连接工厂

        if (factory == null) {
            factory = new ConnectionFactory();
            //设置RabbitMQ相关信息
            //设置RabbitMQ地址
            factory.setHost("127.0.0.1");
            factory.setUsername("caolh");
            factory.setPassword("caolh");
            factory.setVirtualHost("EP.Partner");
            // factory.setPort(2088);

            //关键所在，指定线程池
            ExecutorService service = Executors.newFixedThreadPool(500);
            factory.setSharedExecutor(service);
            factory.setAutomaticRecoveryEnabled(true);
            factory.setConnectionTimeout(15000);// 15秒
            factory.setRequestedHeartbeat(60);
        }

        if (connection == null) {
            connection = factory.newConnection();
        }
        //创建一个通道
        if (channel == null) {
            channel = connection.createChannel();
        }

        return channel;
    }

    /**
     * @author caolh
     * @description: 创建消费者
     * @date:2018/3/20 16:03
     * @param 
     * @return void
     */
    
    @Scheduled(fixedDelay = 1000)
    public void roducer () throws Exception {
        Channel channel = createChannel();
        //  声明一个队列        channel.queueDeclare(QUEUE_NAME, false, false, false, null);

        String message = "Hello RabbitMQ";
        /*
        注1：queueDeclare第一个参数表示队列名称、第二个参数为是否持久化（true表示是，队列将在服务器重启时生存）、第三个参数为是否是独占队列（创建者可以使用的私有队列，断开后自动删除）、第四个参数为当所有消费者客户端连接断开时是否自动删除队列、第五个参数为队列的其他参数
        注2：basicPublish第一个参数为交换机名称、第二个参数为队列映射的路由key、第三个参数为消息的其他属性、第四个参数为发送信息的主体
        * */
        //发送消息到队列中
        channel.basicPublish("EX_AdEffect", "PK_AdEffect", MessageProperties.PERSISTENT_TEXT_PLAIN, message.getBytes("UTF-8"));
        System.out.println("Producer Send +'" + message + "'");
    }
    
    /**
     * @author caolh
     * @description: 创建消费者
     * @date:2018/3/20 16:04
     * @param 
     * @return void
     */
    
    @Scheduled(fixedDelay = 1000)
    public void customer () throws Exception {
        Channel channel = createChannel();
        //每次从队列获取的数量
        channel.basicQos(2);

        boolean autoAck = false;
        GetResponse response = channel.basicGet("Qu_MpChejia_AdEffect", autoAck);
        if (response == null) {

        } else {
            AMQP.BasicProperties props = response.getProps();
            byte[] body = response.getBody();
            long deliveryTag = response.getEnvelope().getDeliveryTag();
            channel.basicAck(deliveryTag, false);
            System.out.println(new String(body) + "'" + deliveryTag);
        }
    }

    /**
     * @author caolh
     * @description: 创建消费者2
     * @date:2018/3/20 16:04
     * @param
     * @return void
     */
    //@Scheduled(fixedDelay = 1000)
    
    public void customer2 () throws Exception {
        Channel channel = createChannel();
        String qu_name = "Qu_MpChejia_AdEffect_2";
        //声明要关注的队列
        channel.queueDeclare("qu_name", false, false, true, null);
        //DefaultConsumer类实现了Consumer接口，通过传入一个频道，
        // 告诉服务器我们需要那个频道的消息，如果频道中有消息，就会执行回调函数handleDelivery
        Consumer consumer = new DefaultConsumer(channel) {
            @Override
            public void handleDelivery(String consumerTag, Envelope envelope,
                                       AMQP.BasicProperties properties, byte[] body)
                    throws IOException {
                String message = new String(body, "UTF-8");
                System.out.println("<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<<Customer Received '" + message + "'");
            }
        };
        //自动回复队列应答 -- RabbitMQ中的消息确认机制
        channel.basicConsume(qu_name, true, consumer);
    }

    protected  void finalize() throws Exception {
        //关闭通道和连接
        channel.close();
        connection.close();
    }


    /**
     * @return void
     * @author caolh
     * @description: MqTest
     * @date:2018/3/15 16:35
     * @Param
     */
    //@Scheduled(fixedDelay = 100000)
    public void sub() throws Exception {
        Channel channel= createChannel();
        System.out.println(channel.messageCount("Qu_MpChejia_AdEffect"));
        System.out.println(channel.consumerCount("Qu_MpChejia_AdEffect"));
    }
}