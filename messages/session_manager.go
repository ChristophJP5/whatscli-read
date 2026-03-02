package messages

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/gdamore/tcell/v2"
	"github.com/gen2brain/beeep"
	_ "github.com/mattn/go-sqlite3" // SQLite driver
	"github.com/normen/whatscli/config"
	"github.com/normen/whatscli/qrcode"
	"github.com/rivo/tview"
	"go.mau.fi/whatsmeow"
	waProto "go.mau.fi/whatsmeow/binary/proto"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// SessionManager deals with the connection and receives commands from the UI
// it updates the UI accordingly
type SessionManager struct {
	db              *MessageDatabase
	currentReceiver string // currently selected chat for message handling
	uiHandler       UiMessageHandler
	client          *whatsmeow.Client
	container       *sqlstore.Container
	BatteryChannel  chan BatteryMsg
	StatusChannel   chan StatusMsg
	CommandChannel  chan Command
	ChatChannel     chan Chat
	ContactChannel  chan Contact
	TextChannel     chan *waProto.Message
	statusInfo      SessionStatus
	lastSent        time.Time
	started         bool
	eventHandler    *eventHandler
}

// initialize the SessionManager
func (sm *SessionManager) Init(handler UiMessageHandler) {
	sm.db = &MessageDatabase{}
	sm.db.Init()
	sm.uiHandler = handler
	sm.BatteryChannel = make(chan BatteryMsg, 10)
	sm.StatusChannel = make(chan StatusMsg, 10)
	sm.CommandChannel = make(chan Command, 10)
	sm.ChatChannel = make(chan Chat, 10)
	sm.ContactChannel = make(chan Contact, 10)
	sm.TextChannel = make(chan *waProto.Message, 10)
	sm.eventHandler = &eventHandler{sm: sm}
}

// starts the receiver and message handling go routine
func (sm *SessionManager) StartManager() error {
	if sm.started {
		return errors.New("session manager running, send commands to control")
	}
	sm.started = true
	go sm.runManager()
	return nil
}

func (sm *SessionManager) runManager() error {
	client, err := sm.getConnection()
	if err != nil {
		sm.uiHandler.PrintError(fmt.Errorf("failed to create WhatsApp connection: %v", err))
		return err
	}
	
	if client == nil {
		sm.uiHandler.PrintError(errors.New("could not establish WhatsApp connection"))
		return errors.New("could not establish WhatsApp connection")
	}
	
	err = sm.loginWithConnection(client)
	if err != nil {
		sm.uiHandler.PrintError(err)
	}
	
	for sm.started == true {
		select {
		case command := <-sm.CommandChannel:
			sm.execCommand(command)
		case batteryMsg := <-sm.BatteryChannel:
			sm.statusInfo.BatteryLoading = batteryMsg.loading
			sm.statusInfo.BatteryPowersave = batteryMsg.powersave
			sm.statusInfo.BatteryCharge = batteryMsg.charge
			sm.uiHandler.SetStatus(sm.statusInfo)
		case statusMsg := <-sm.StatusChannel:
			prevStatus := sm.statusInfo.Connected
			if statusMsg.err != nil {
			} else {
				sm.statusInfo.Connected = statusMsg.connected
			}
			
			if sm.client != nil {
				sm.statusInfo.Connected = sm.client.IsConnected()
			} else {
				sm.statusInfo.Connected = false
			}
			
			sm.uiHandler.SetStatus(sm.statusInfo)
			if prevStatus != sm.statusInfo.Connected {
				if sm.statusInfo.Connected {
					sm.uiHandler.PrintText("connected")
				} else {
					sm.uiHandler.PrintText("disconnected")
				}
			}
		}
	}
	
	fmt.Fprintln(sm.uiHandler.GetWriter(), "closing the receiver")
	if sm.client != nil {
		sm.client.Disconnect()
	}
	return nil
}

// set the currently selected chat
func (sm *SessionManager) setCurrentReceiver(id string) {
	sm.currentReceiver = id
	screen := sm.getMessages(id)
	sm.uiHandler.NewScreen(screen)
}

// gets an existing connection or creates one
func (sm *SessionManager) getConnection() (*whatsmeow.Client, error) {
	if sm.client == nil {
		// Create database store for WhatsApp
		dbPath := config.GetSessionFilePath() + ".db"
		container, err := sqlstore.New(context.Background(), "sqlite3", "file:"+dbPath+"?_foreign_keys=on", waLog.Noop)
		if err != nil {
			return nil, fmt.Errorf("failed to connect to database: %v", err)
		}
		
		// Get device store
		deviceStore, err := container.GetFirstDevice(context.Background())
		if err != nil {
			return nil, fmt.Errorf("failed to get device: %v", err)
		}
		
		// Create client
		client := whatsmeow.NewClient(deviceStore, waLog.Noop)
		
		// Set event handler
		client.AddEventHandler(sm.eventHandler.Handle)
		
		sm.client = client
		sm.container = container
	}
	
	return sm.client, nil
}

// login logs in the user. It tries to see if a session already exists. If not, tries to create a
// new one using qr scanned on the terminal.
func (sm *SessionManager) login() error {
	// Clear any existing connection for retry
	sm.client = nil
	
	client, err := sm.getConnection()
	if err != nil {
		return fmt.Errorf("failed to create WhatsApp connection: %v", err)
	}
	
	if client == nil {
		return errors.New("could not establish WhatsApp connection")
	}
	
	// Try to log in
	return sm.loginWithConnection(client)
}

// loginWithConnection logs in the user using a provided connection. It tries to see if a session already exists. If not, tries to create a
// new one using qr scanned on the terminal.
func (sm *SessionManager) loginWithConnection(client *whatsmeow.Client) error {
	sm.uiHandler.PrintText("connecting..")
	
	// Ensure connection is clean before starting
	if client.IsConnected() {
		client.Disconnect()
		sm.StatusChannel <- StatusMsg{false, nil}
		// Small pause to ensure disconnection completes
		time.Sleep(500 * time.Millisecond)
	}
	
	// Check if we need to pair
	if client.Store.ID == nil {
		// Need to pair with QR code
		return sm.loginWithQRCode(client)
	}
	
	// We have credentials, try connecting
	err := client.Connect()
	if err != nil {
		// If we get authentication errors, we may need to re-pair
		if errors.Is(err, whatsmeow.ErrNotConnected) || 
		   errors.Is(err, whatsmeow.ErrNotLoggedIn) {
			sm.uiHandler.PrintText("Session expired, need to scan QR code again")
			
			// Clear the device from the store
			err := client.Store.Delete(context.Background())
			if err != nil {
				return fmt.Errorf("failed to clear expired session: %v", err)
			}
			
			// Recreate the client
			sm.client = nil
			client, err = sm.getConnection()
			if err != nil {
				return fmt.Errorf("failed to create new connection: %v", err)
			}
			
			// Try pairing
			return sm.loginWithQRCode(client)
		}
		
		return fmt.Errorf("connection failed: %v", err)
	}
	
	sm.uiHandler.PrintText("Session restored successfully")
	sm.StatusChannel <- StatusMsg{true, nil}
	
	// Load existing chats after successful connection
	go sm.loadRecentChats()
	
	return nil
}

// Helper method to login with QR code
func (sm *SessionManager) loginWithQRCode(client *whatsmeow.Client) error {
	sm.uiHandler.PrintText("Please scan the QR code with your phone")
	
	// Request QR code
	qrChan, _ := client.GetQRChannel(context.Background())
	err := client.Connect()
	if err != nil {
		return fmt.Errorf("error connecting to WhatsApp: %v", err)
	}
	
	for evt := range qrChan {
		if evt.Event == "code" {
			// Convert to ASCII QR code and print
			terminal := qrcode.New()
			terminal.SetOutput(tview.ANSIWriter(sm.uiHandler.GetWriter()))
			terminal.Get(evt.Code).Print()
			
		} else if evt.Event == "success" {
			sm.uiHandler.PrintText("Successfully logged in!")
			sm.StatusChannel <- StatusMsg{true, nil}
			
			// Load existing chats after successful login
			go sm.loadRecentChats()
			
			return nil
		} else {
			sm.uiHandler.PrintText("QR event: " + evt.Event)
		}
	}
	
	return errors.New("QR code channel closed without success")
}

// loadRecentChats fetches recent chats from WhatsApp and adds them to the database
func (sm *SessionManager) loadRecentChats() {
	if sm.client == nil || !sm.client.IsConnected() {
		sm.uiHandler.PrintError(errors.New("not connected to WhatsApp"))
		return
	}
	
	sm.uiHandler.PrintText("Loading recent chats...")
	
	// Load contacts first to ensure proper name display
	sm.loadContacts()
	
	// Try to get all chats through the whatsmeow API
	if sm.client.Store != nil && sm.client.Store.Contacts != nil {
		contacts, err := sm.client.Store.Contacts.GetAllContacts(context.Background())
		if err != nil {
			sm.uiHandler.PrintError(fmt.Errorf("failed to load contacts for chat list: %v", err))
			return
		}
		
		// Process each contact as a potential chat
		chatCount := 0
		for jid, contact := range contacts {
			if !contact.Found {
				continue
			}
			
			// Skip non-chat JIDs
			if jid.Server != "s.whatsapp.net" && jid.Server != "g.us" {
				continue
			}
			
			jidStr := jid.String()
			
			// Create a Chat object
			isGroup := jid.Server == "g.us"
			
			// Pick the best name available
			var name string
			if isGroup {
				// For groups, try to get the group info
				groupInfo, err := sm.client.GetGroupInfo(context.Background(), jid)
				if err == nil && groupInfo.Name != "" {
					name = groupInfo.Name
				} else {
					name = "Group: " + jid.User
				}
			} else {
				// For contacts, use the full name first, then pushname, then JID
				name = contact.FullName
				if name == "" {
					name = contact.PushName
				}
				if name == "" {
					name = jid.User
				}
			}
			
			chatObj := Chat{
				Id:          jidStr,
				IsGroup:     isGroup,
				Name:        name,
				Unread:      0,
				LastMessage: 0, // no messages yet; history sync will provide real timestamps
			}
			
			// Add to database
			sm.db.AddChat(chatObj)
			chatCount++
		}
		
		// Update UI with the new chat list
		sm.uiHandler.SetChats(sm.db.GetChatIds())
		
		sm.uiHandler.PrintText(fmt.Sprintf("Loaded %d contacts as chats", chatCount))
	} else {
		sm.uiHandler.PrintError(errors.New("failed to access contacts store"))
	}
}

// loadContacts loads contacts from the WhatsApp address book
func (sm *SessionManager) loadContacts() {
	if sm.client == nil || sm.client.Store == nil {
		return
	}
	
	// Get all contacts from the store - GetAllContacts returns contacts and an error
	contactCount := 0
	contacts, err := sm.client.Store.Contacts.GetAllContacts(context.Background())
	if err != nil {
		sm.uiHandler.PrintError(fmt.Errorf("failed to load contacts: %v", err))
		return
	}
	
	for jid, contact := range contacts {
		if !contact.Found {
			continue
		}
		
		// Determine best name to use
		name := contact.FullName
		if name == "" {
			name = contact.PushName
		}
		if name == "" {
			name = jid.User
		}
		
		// Create Contact object
		contactObj := Contact{
			Id:    jid.String(),
			Name:  name,
			Short: contact.PushName,
		}
		
		// Add to database
		sm.db.AddContact(contactObj)
		contactCount++
	}
	
	if contactCount > 0 {
		sm.uiHandler.PrintText(fmt.Sprintf("Loaded %d contacts", contactCount))
	}
}

// Helper functions to handle nil pointers safely
func stringOrEmpty(ptr *string) string {
	if ptr == nil {
		return ""
	}
	return *ptr
}

func boolOrFalse(ptr *bool) bool {
	if ptr == nil {
		return false
	}
	return *ptr
}

func uint64OrZero(ptr *uint64) uint64 {
	if ptr == nil {
		return 0
	}
	return *ptr
}

// getChatName returns the best display name for a chat
func (sm *SessionManager) getChatName(jid types.JID) string {
	// For groups, use the group name if available
	if jid.Server == "g.us" {
		// Try to get group info from the store
		groupInfo, err := sm.client.GetGroupInfo(context.Background(), jid)
		if err == nil && groupInfo.Name != "" {
			return groupInfo.Name
		}
		return "Group Chat"
	}
	
	// For individual chats, try to get the contact name
	if sm.client != nil && sm.client.Store != nil {
		contact, err := sm.client.Store.Contacts.GetContact(context.Background(), jid)
		if err == nil && contact.Found {
			if contact.FullName != "" {
				return contact.FullName
			}
			if contact.PushName != "" {
				return contact.PushName
			}
		}
	}
	
	// Fallback to JID
	return sm.db.GetIdName(jid.String())
}

// disconnects the session
func (sm *SessionManager) disconnect() error {
	if sm.client != nil && sm.client.IsConnected() {
		sm.client.Disconnect()
		sm.StatusChannel <- StatusMsg{false, nil}
	}
	return nil
}

// logout logs out the user, deletes session file
func (sm *SessionManager) logout() error {
	if sm.client == nil {
		sm.StatusChannel <- StatusMsg{false, nil}
		sm.uiHandler.PrintText("Already logged out")
		return nil
	}
	
	if sm.client.IsConnected() {
		sm.client.Disconnect()
	}
	
	// Delete device from store
	if sm.client.Store != nil {
		err := sm.client.Store.Delete(context.Background())
		if err != nil {
			sm.uiHandler.PrintText("Warning: Couldn't properly remove session: " + err.Error())
		}
	}
	
	// Reset client
	sm.client = nil
	
	sm.uiHandler.PrintText("Successfully logged out")
	sm.StatusChannel <- StatusMsg{false, nil}
	return nil
}

// executes a command
func (sm *SessionManager) execCommand(command Command) {
	cmd := command.Name
	switch cmd {
	default:
		sm.uiHandler.PrintText("[" + config.Config.Colors.Negative + "]Unknown command: [-]" + cmd)
	case "backlog":
		if sm.currentReceiver != "" {
			existingMessages := sm.db.GetMessages(sm.currentReceiver)
			if len(existingMessages) > 0 {
				sm.uiHandler.PrintText(fmt.Sprintf("This chat has %d messages in the current session.", len(existingMessages)))
			} else {
				sm.uiHandler.PrintText("No messages in this session. WhatsApp only sends message history when a new device is paired.")
				sm.uiHandler.PrintText("Use [::b]/reset[::-] to remove the session and rescan the QR code to reload history.")
			}
		} else {
			sm.printCommandUsage("backlog", "-> only works in a chat")
		}
	case "login", "connect":
		err := sm.login()
		if err != nil {
			sm.uiHandler.PrintError(fmt.Errorf("WhatsApp connection failed: %v", err))
			sm.uiHandler.PrintText("Try using /reset to completely reset the connection")
		} else {
			sm.uiHandler.PrintText("Successfully connected to WhatsApp")
		}
	case "reset":
		// Fully reset everything
		if sm.client != nil {
			if sm.client.IsConnected() {
				sm.client.Disconnect()
			}
			
			if sm.client.Store != nil {
				err := sm.client.Store.Delete(context.Background())
				if err != nil {
					sm.uiHandler.PrintText("Warning: Couldn't remove session: " + err.Error())
				}
			}
		}
		
		sm.client = nil
		sm.container = nil
		
		// Remove the DB file
		dbPath := config.GetSessionFilePath() + ".db"
		err := os.Remove(dbPath)
		if err != nil && !os.IsNotExist(err) {
			sm.uiHandler.PrintText("Warning: Couldn't remove database file: " + err.Error())
		}
		
		sm.uiHandler.PrintText("Session reset. Use /connect to reconnect with a new QR code.")
		sm.StatusChannel <- StatusMsg{false, nil}
	case "disconnect":
		sm.uiHandler.PrintError(sm.disconnect())
	case "logout":
		sm.uiHandler.PrintError(sm.logout())
	case "send":
		if checkParam(command.Params, 2) {
			receiver := command.Params[0]
			textParams := command.Params[1:]
			text := strings.Join(textParams, " ")
			sm.sendText(receiver, text)
		} else {
			sm.printCommandUsage("send", "[chat-id[] [message text[]")
		}
	case "select":
		if checkParam(command.Params, 1) {
			sm.setCurrentReceiver(command.Params[0])
		} else {
			sm.printCommandUsage("select", "[chat-id[]")
		}
	case "read":
		if sm.currentReceiver != "" {
			// TODO: Implement marking messages as read in whatsmeow
			sm.uiHandler.PrintText("Read command not implemented yet with the new backend")
		} else {
			sm.printCommandUsage("read", "-> only works in a chat")
		}
	case "info":
		if checkParam(command.Params, 1) {
			sm.uiHandler.PrintText(sm.db.GetMessageInfo(command.Params[0]))
		} else {
			sm.printCommandUsage("info", "[message-id[]")
		}
	case "colorlist":
		out := ""
		for idx, _ := range tcell.ColorNames {
			out = out + "[" + idx + "]" + idx + "[-]\n"
		}
		sm.uiHandler.PrintText(out)
	case "more":
		sm.uiHandler.PrintText("More command not implemented yet with the new backend")
	}
}

// helper for built-in command help
func (sm *SessionManager) printCommandUsage(command string, usage string) {
	sm.uiHandler.PrintText("[" + config.Config.Colors.Negative + "]Usage:[-] " + command + " " + usage)
}

// check if parameters for command are okay
func checkParam(arr []string, length int) bool {
	if arr == nil || len(arr) < length {
		return false
	}
	return true
}

// get all messages for one chat id
func (sm *SessionManager) getMessages(wid string) []Message {
	msgs := sm.db.GetMessages(wid)
	ids := []Message{}
	for _, msg := range msgs {
		ids = append(ids, msg)
	}
	return ids
}

// sends text to whatsapp id
func (sm *SessionManager) sendText(wid string, text string) {
	if sm.client == nil || !sm.client.IsConnected() {
		sm.uiHandler.PrintError(errors.New("not connected to WhatsApp"))
		return
	}
	
	// Parse JID
	receiver, err := types.ParseJID(wid)
	if err != nil {
		sm.uiHandler.PrintError(fmt.Errorf("invalid JID: %v", err))
		return
	}
	
	// Create message
	msg := &waProto.Message{
		Conversation: proto.String(text),
	}
	
	// Send message
	sm.lastSent = time.Now()
	resp, err := sm.client.SendMessage(context.Background(), receiver, msg)
	
	if err != nil {
		sm.uiHandler.PrintError(fmt.Errorf("failed to send message: %v", err))
	} else {
		// Create a Message struct to save to the database
		newMsg := Message{
			Id:          resp.ID,
			ChatId:      wid,
			FromMe:      true,
			Timestamp:   uint64(time.Now().Unix()),
			Text:        text,
			ContactId:   sm.client.Store.ID.String(),
			ContactName: "Me",
			ContactShort: "Me",
		}
		
		sm.db.AddMessage(newMsg)
		
		if sm.currentReceiver == wid {
			sm.uiHandler.NewMessage(newMsg)
		}
	}
}

// notify will send a notification via beeep if EnableNotification is true. If
// UseTerminalBell is true it will send a terminal bell instead.
func notify(title, message string) error {
	if !config.Config.General.EnableNotifications {
		return nil
	} else if config.Config.General.UseTerminalBell {
		_, err := fmt.Printf("\a")
		return err
	}
	return beeep.Notify(title, message, "")
}

// Event handler for whatsmeow events
type eventHandler struct {
	sm *SessionManager
}

func (eh *eventHandler) Handle(evt interface{}) {
	switch v := evt.(type) {
	case *events.Message:
		eh.handleMessage(v)
	case *events.HistorySync:
		eh.handleHistorySync(v)
	case *events.Connected:
		eh.sm.StatusChannel <- StatusMsg{true, nil}
	case *events.Disconnected:
		eh.sm.StatusChannel <- StatusMsg{false, nil}
	case *events.LoggedOut:
		eh.sm.StatusChannel <- StatusMsg{false, nil}
		reasonText := fmt.Sprintf("%v", v.Reason)
		eh.sm.uiHandler.PrintText("Logged out: " + reasonText)
	}
}

// handleHistorySync processes history sync events that WhatsApp sends after a new device is paired
func (eh *eventHandler) handleHistorySync(evt *events.HistorySync) {
	conversations := evt.Data.GetConversations()
	if len(conversations) == 0 {
		return
	}

	chatCount := 0
	msgCount := 0
	for _, conv := range conversations {
		chatID := conv.GetID()
		if chatID == "" {
			continue
		}

		jid, err := types.ParseJID(chatID)
		if err != nil {
			continue
		}

		name := conv.GetName()
		if name == "" {
			name = conv.GetDisplayName()
		}
		if name == "" {
			name = jid.User
		}

		isGroup := jid.Server == "g.us"
		lastMsgTS := int64(conv.GetConversationTimestamp())
		if lastMsgTS == 0 {
			lastMsgTS = time.Now().Unix()
		}

		chatObj := Chat{
			Id:          jid.String(),
			IsGroup:     isGroup,
			Name:        name,
			Unread:      int(conv.GetUnreadCount()),
			LastMessage: lastMsgTS,
		}
		eh.sm.db.AddChat(chatObj)
		chatCount++

		// Process messages in this conversation
		for _, histMsg := range conv.GetMessages() {
			webMsg := histMsg.GetMessage()
			if webMsg == nil {
				continue
			}

			msgID := webMsg.GetKey().GetID()
			if msgID == "" {
				continue
			}

			// Skip pure stub/system messages (no message body at all)
			if webMsg.GetMessage() == nil && webMsg.GetMessageStubType() != 0 {
				continue
			}

			text := extractTextFromWebMsg(webMsg)

			fromMe := webMsg.GetKey().GetFromMe()
			timestamp := webMsg.GetMessageTimestamp()
			pushName := webMsg.GetPushName()

			senderJID := chatID
			if fromMe && eh.sm.client != nil && eh.sm.client.Store.ID != nil {
				senderJID = eh.sm.client.Store.ID.String()
			} else if participant := webMsg.GetKey().GetParticipant(); participant != "" {
				senderJID = participant
			}

			// Resolve the best display name for this sender
			contactName := pushName
			contactShort := pushName
			if !fromMe {
				if contactName == "" {
					// For 1-on-1 chats, the conversation name IS the person's name
					if !isGroup {
						contactName = name
						contactShort = name
					} else {
						// For groups, fall back to the sender JID user part
						if p, err2 := types.ParseJID(senderJID); err2 == nil {
							contactShort = p.User
							contactName = p.User
						}
					}
				}
			}

			msg := Message{
				Id:           msgID,
				ChatId:       jid.String(),
				FromMe:       fromMe,
				Timestamp:    timestamp,
				Text:         text,
				ContactId:    senderJID,
				ContactName:  contactName,
				ContactShort: contactShort,
			}
			eh.sm.db.AddMessage(msg)
			msgCount++
		}
	}

	if chatCount > 0 || msgCount > 0 {
		eh.sm.uiHandler.PrintText(fmt.Sprintf("History sync (%s): %d chats, %d messages", evt.Data.GetSyncType(), chatCount, msgCount))
		eh.sm.uiHandler.SetChats(eh.sm.db.GetChatIds())
		if eh.sm.currentReceiver != "" {
			eh.sm.uiHandler.NewScreen(eh.sm.getMessages(eh.sm.currentReceiver))
		}
	}
}

// extractTextFromWebMsg extracts displayable text from a WebMessageInfo
func extractTextFromWebMsg(webMsg *waProto.WebMessageInfo) string {
	m := webMsg.GetMessage()
	if m == nil {
		return "[Message]"
	}
	if text := m.GetConversation(); text != "" {
		return text
	}
	if ext := m.GetExtendedTextMessage(); ext != nil {
		if text := ext.GetText(); text != "" {
			return text
		}
	}
	if img := m.GetImageMessage(); img != nil {
		if caption := img.GetCaption(); caption != "" {
			return "[IMAGE] " + caption
		}
		return "[IMAGE]"
	}
	if m.GetVideoMessage() != nil {
		if caption := m.GetVideoMessage().GetCaption(); caption != "" {
			return "[VIDEO] " + caption
		}
		return "[VIDEO]"
	}
	if m.GetAudioMessage() != nil {
		return "[AUDIO]"
	}
	if doc := m.GetDocumentMessage(); doc != nil {
		if title := doc.GetTitle(); title != "" {
			return "[DOCUMENT] " + title
		}
		return "[DOCUMENT]"
	}
	if m.GetStickerMessage() != nil {
		return "[STICKER]"
	}
	if reaction := m.GetReactionMessage(); reaction != nil {
		if text := reaction.GetText(); text != "" {
			return "[REACTION] " + text
		}
		return "[REACTION]"
	}
	if m.GetLocationMessage() != nil {
		return "[LOCATION]"
	}
	if m.GetContactMessage() != nil {
		return "[CONTACT]"
	}
	if m.GetLiveLocationMessage() != nil {
		return "[LIVE LOCATION]"
	}
	if m.GetPollCreationMessage() != nil {
		return "[POLL] " + m.GetPollCreationMessage().GetName()
	}
	if m.GetProtocolMessage() != nil {
		// Skip protocol/system messages silently
		return ""
	}
	return "[Message]"
}

// Handle incoming messages
func (eh *eventHandler) handleMessage(evt *events.Message) {
	chatJID := evt.Info.Chat.String()
	timestamp := uint64(evt.Info.Timestamp.Unix())

	text := ""
	m := evt.Message
	if m != nil {
		if t := m.GetConversation(); t != "" {
			text = t
		} else if ext := m.GetExtendedTextMessage(); ext != nil {
			text = ext.GetText()
		} else if img := m.GetImageMessage(); img != nil {
			if c := img.GetCaption(); c != "" {
				text = "[IMAGE] " + c
			} else {
				text = "[IMAGE]"
			}
		} else if m.GetVideoMessage() != nil {
			if c := m.GetVideoMessage().GetCaption(); c != "" {
				text = "[VIDEO] " + c
			} else {
				text = "[VIDEO]"
			}
		} else if m.GetAudioMessage() != nil {
			text = "[AUDIO]"
		} else if m.GetDocumentMessage() != nil {
			text = "[DOCUMENT]"
		} else if m.GetStickerMessage() != nil {
			text = "[STICKER]"
		} else if reaction := m.GetReactionMessage(); reaction != nil {
			text = "[REACTION] " + reaction.GetText()
		} else if m.GetLocationMessage() != nil {
			text = "[LOCATION]"
		} else if m.GetProtocolMessage() != nil {
			// skip protocol/system messages
			return
		}
	}

	if text == "" {
		return
	}

	msg := Message{
		Id:           evt.Info.ID,
		ChatId:       chatJID,
		FromMe:       evt.Info.IsFromMe,
		Timestamp:    timestamp,
		Text:         text,
		ContactId:    evt.Info.Sender.String(),
		ContactName:  eh.getContactName(evt.Info.Sender),
		ContactShort: eh.getContactShort(evt.Info.Sender),
	}

	eh.sm.db.AddMessage(msg)

	if chatJID == eh.sm.currentReceiver {
		eh.sm.uiHandler.NewMessage(msg)
	} else if !evt.Info.IsFromMe && timestamp > uint64(time.Now().Unix()-30) {
		eh.sm.db.NewUnreadChat(chatJID)
		if err := notify(eh.getContactShort(evt.Info.Sender), text); err != nil {
			eh.sm.uiHandler.PrintError(err)
		}
	}

	eh.sm.uiHandler.SetChats(eh.sm.db.GetChatIds())
}

// Helper to get contact name
func (eh *eventHandler) getContactName(jid types.JID) string {
	if eh.sm.client != nil && eh.sm.client.Store != nil {
		contact, err := eh.sm.client.Store.Contacts.GetContact(context.Background(), jid)
		if err == nil && contact.Found && contact.FullName != "" {
			return contact.FullName
		}
	}
	
	// Fallback to the database
	return eh.sm.db.GetIdName(jid.String())
}

// Helper to get short contact name
func (eh *eventHandler) getContactShort(jid types.JID) string {
	if eh.sm.client != nil && eh.sm.client.Store != nil {
		contact, err := eh.sm.client.Store.Contacts.GetContact(context.Background(), jid)
		if err == nil && contact.Found && contact.PushName != "" {
			return contact.PushName
		}
	}
	
	// Fallback to the database
	return eh.sm.db.GetIdShort(jid.String())
}
