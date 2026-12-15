package connector

import "maunium.net/go/mautrix/bridgev2/commands"

// Help sections of the bridge's own commands. bridgev2 sorts sections by Order and groups commands by
// the whole HelpSection value, so the names must stay distinct from the built-in ones. The orders sit
// between bridgev2's "Starting and managing chats" (20) and "Administration" (50).
var (
	HelpSectionContacts    = commands.HelpSection{Name: "Contacts (roster)", Order: 21}
	HelpSectionGroupChats  = commands.HelpSection{Name: "Group chats (MUC)", Order: 22}
	HelpSectionCardDAV     = commands.HelpSection{Name: "CardDAV contact import", Order: 23}
	HelpSectionCalls       = commands.HelpSection{Name: "Phone calls", Order: 24}
	HelpSectionDiagnostics = commands.HelpSection{Name: "Diagnostics", Order: 40}
)
