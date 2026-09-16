package rabbitmq

import (
	"fmt"
	

	amqp "github.com/rabbitmq/amqp091-go"
)



type Client struct{
	conn *amqp.Connection
}

func NewClient(host string,port string,user string,password string,vhost string) (*Client,error){


	url := fmt.Sprintf("amqp://%s:%s@%s:%s/%s",user,password,host,port,vhost)
	conn, err := amqp.Dial(url)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to rabbitmq: %w", err)
	}

	return &Client{
		conn: conn,
	}, nil
}

func (c *Client) Setup() error {

	ch, err := c.conn.Channel()
	if err != nil {
		return fmt.Errorf("failed to open rabbitmq channel: %w", err)
	}
	defer ch.Close()

	err = ch.ExchangeDeclare("job.exchange","direct",true,false,false,false,nil,)
	if err != nil {
		return fmt.Errorf("failed to declare exchange: %w", err)
	}

	_, err = ch.QueueDeclare("job.queue",true,false,false,false,nil,)
	if err != nil {
		return fmt.Errorf("failed to declare queue: %w", err)
	}

	err = ch.QueueBind("job.queue","job","job.exchange",false,nil,)
	if err != nil {
		return fmt.Errorf("failed to bind queue: %w", err)
	}

	return nil
}

func (c *Client) Connection() *amqp.Connection{
	return c.conn
}