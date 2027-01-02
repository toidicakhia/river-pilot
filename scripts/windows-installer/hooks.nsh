; The words of the Windows installer's first and last pages, and where its header
; picture stands. Tauri's template includes this file before it defines its pages,
; so MUI takes these in place of its own. $(^NameDA) is the name of the product
; being installed: every build shares this file.

!define MUI_HEADERIMAGE_RIGHT

!define MUI_WELCOMEPAGE_TITLE "Welcome to $(^NameDA)"
!define MUI_WELCOMEPAGE_TEXT "River Pilot is a new harness for your most ambitious projects. It plans ahead and spins up teams of agents to help you achieve more.$\r$\n$\r$\nThis installs $(^NameDA) for your Windows account only. You don't need to be an administrator.$\r$\n$\r$\n$_CLICK"

!define MUI_FINISHPAGE_TITLE "$(^NameDA) is ready"
!define MUI_FINISHPAGE_TEXT "Open it to connect a model provider and start your first thread."
