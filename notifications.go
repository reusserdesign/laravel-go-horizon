package horizon

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"html"

	"go.laravel.com/mail"
	"go.laravel.com/notification"
	"go.laravel.com/slack"
	"go.laravel.com/sms"
)

// longWaitNotification tells Config.Notify about a LongWaitDetected, in
// the words of Laravel's LongWaitDetected notification.
type longWaitNotification struct {
	LongWaitDetected
	// name is Config.Name.
	name string
}

func longWait(e LongWaitDetected, name string) longWaitNotification {
	return longWaitNotification{LongWaitDetected: e, name: name}
}

// signature names the queue, for the lock that sends one notification
// about it every five minutes.
func (n longWaitNotification) signature() string {
	sum := md5.Sum([]byte(n.Connection + n.Queue))

	return hex.EncodeToString(sum[:])
}

func (n longWaitNotification) line() string {
	return fmt.Sprintf("The %q queue on the %q connection has a wait time of %d seconds.", n.Queue, n.Connection, n.Seconds)
}

// Messages returns the notification's email, Slack message, and text.
func (n longWaitNotification) Messages(_ context.Context, routes notification.Routes) (notification.Messages, error) {
	subject := "Long Queue Wait Detected"
	if n.name != "" {
		subject = n.name + ": " + subject
	}
	content := fmt.Sprintf("[%s] %s", n.name, n.line())

	messages := notification.Messages{}
	if _, ok := routes["mail"]; ok {
		messages.Mail = mail.Message{
			Subject: subject,
			Text:    "Oh no! Something needs your attention.\n\n" + n.line(),
			HTML:    "<h1>Oh no! Something needs your attention.</h1><p>" + html.EscapeString(n.line()) + "</p>",
		}
	}
	if _, ok := routes["slack"]; ok {
		messages.Channels = append(messages.Channels, slack.Message{
			Text:     slack.Markdownf("*Long Wait Detected*\nOh no! Something needs your attention.\n%s", content),
			Username: "Laravel Horizon",
			IconURL:  "https://laravel.com/assets/img/horizon-48px.png",
		})
	}
	if _, ok := routes["sms"]; ok {
		messages.Channels = append(messages.Channels, sms.Text{Body: content})
	}

	return messages, nil
}
