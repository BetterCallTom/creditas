package main

import (
  "bytes"
  "encoding/json"
  "fmt"
  "log/slog"
  "net/http"
  "os"
  "regexp"
  "strings"
  "time"
)

type falcoEvent struct {
  Rule         string         `json:"rule"`
  Priority     string         `json:"priority"`
  Output       string         `json:"output"`
  OutputFields map[string]any `json:"output_fields"`
}

type embedFooter struct {
  Text string `json:"text"`
}

type embed struct {
  Title       string      `json:"title"`
  Description string      `json:"description"`
  Color       int         `json:"color"`
  Footer      embedFooter `json:"footer"`
}

type discordMessage struct {
  Embeds []embed `json:"embeds"`
}

type ruleTemplate struct {
  Emoji       string
  Title       string
  Description string
}

const footerText = "Mensagem gerada automaticamente pelo Falco"
const defaultColor = 0x3498DB

var discordWebhookURL = os.Getenv("DISCORD_WEBHOOKURL")

var discordClient = &http.Client{Timeout: 10 * time.Second}

var placeholderPattern = regexp.MustCompile(`\{[^{}]+\}`)

var priorityColors = map[string]int{
  "Emergency":     0xE74C3C,
  "Alert":         0xE74C3C,
  "Critical":      0xE74C3C,
  "Error":         0xE74C3C,
  "Warning":       0xE67E22,
  "Notice":        0x2ECC71,
  "Informational": 0x3498DB,
  "Debug":         0x3498DB,
}

var ruleTemplates = map[string]ruleTemplate{
  "Terminal shell in container": {
    Emoji:       "🛡️",
    Title:       "Shell aberto em container",
    Description: "o usuário **{user.name}** abriu um shell (**{proc.name}**) no pod **{k8s.pod.name}** ({k8s.ns.name})",
  },
  "Read sensitive file untrusted": {
    Emoji:       "🔑",
    Title:       "Leitura de arquivo sensível",
    Description: "o processo **{proc.name}** leu **{fd.name}** no pod **{k8s.pod.name}** ({k8s.ns.name})",
  },
  "Write below binary dir": {
    Emoji:       "⚠️",
    Title:       "Escrita em diretório de binários",
    Description: "o processo **{proc.name}** escreveu em **{fd.name}** no pod **{k8s.pod.name}** ({k8s.ns.name})",
  },
  "Write below etc": {
    Emoji:       "⚠️",
    Title:       "Escrita em /etc",
    Description: "o processo **{proc.name}** escreveu em **{fd.name}** no pod **{k8s.pod.name}** ({k8s.ns.name})",
  },
  "Launch Package Management Process in Container": {
    Emoji:       "📦",
    Title:       "Gerenciador de pacotes em container",
    Description: "o comando **{proc.cmdline}** foi executado no pod **{k8s.pod.name}** ({k8s.ns.name})",
  },
}

func fillTemplate(templateText string, fields map[string]any) string {
  return placeholderPattern.ReplaceAllStringFunc(templateText, func(placeholder string) string {
    fieldName := strings.Trim(placeholder, "{}")
    fieldValue, exists := fields[fieldName]
    if !exists || fieldValue == nil {
      return "n/d"
    }
    return fmt.Sprint(fieldValue)
  })
}

func buildMessage(event falcoEvent) discordMessage {
  template, known := ruleTemplates[event.Rule]
  title := "🚨 " + event.Rule
  description := event.Output
  if known {
    title = template.Emoji + " " + template.Title
    description = fillTemplate(template.Description, event.OutputFields)
  }
  color, hasColor := priorityColors[event.Priority]
  if !hasColor {
    color = defaultColor
  }
  return discordMessage{
    Embeds: []embed{
      {
        Title:       title,
        Description: "**Alerta**: " + description,
        Color:       color,
        Footer:      embedFooter{Text: footerText},
      },
    },
  }
}

func sendToDiscord(message discordMessage) error {
  body, marshalError := json.Marshal(message)
  if marshalError != nil {
    return marshalError
  }
  response, postError := discordClient.Post(discordWebhookURL, "application/json", bytes.NewReader(body))
  if postError != nil {
    return postError
  }
  defer response.Body.Close()
  if response.StatusCode >= 300 {
    return fmt.Errorf("discord respondeu %d", response.StatusCode)
  }
  return nil
}

func handleEvent(responseWriter http.ResponseWriter, request *http.Request) {
  var event falcoEvent
  if decodeError := json.NewDecoder(request.Body).Decode(&event); decodeError != nil {
    http.Error(responseWriter, "payload inválido", http.StatusBadRequest)
    return
  }
  slog.Info("evento recebido", "regra", event.Rule, "prioridade", event.Priority)
  if sendError := sendToDiscord(buildMessage(event)); sendError != nil {
    slog.Error("falha ao enviar para o discord", "erro", sendError)
    http.Error(responseWriter, "falha no envio", http.StatusBadGateway)
    return
  }
  responseWriter.WriteHeader(http.StatusOK)
}

func main() {
  if discordWebhookURL == "" {
    slog.Error("variável DISCORD_WEBHOOKURL não definida")
    os.Exit(1)
  }
  http.HandleFunc("/", handleEvent)
  slog.Info("falco-notifier iniciado", "address", ":8080")
  if serverError := http.ListenAndServe(":8080", nil); serverError != nil {
    slog.Error("servidor encerrado", "erro", serverError)
    os.Exit(1)
  }
}