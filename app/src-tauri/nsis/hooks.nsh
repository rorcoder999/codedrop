!macro NSIS_HOOK_POSTINSTALL
  ; Allow LocalSend / Nearby discovery & HTTPS transfer on Private networks (TCP/UDP 53317)
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name="CodeDrop Nearby (TCP)"'
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name="CodeDrop Nearby (UDP)"'
  nsExec::ExecToLog 'netsh advfirewall firewall add rule name="CodeDrop Nearby (TCP)" dir=in action=allow protocol=TCP localport=53317 profile=private'
  nsExec::ExecToLog 'netsh advfirewall firewall add rule name="CodeDrop Nearby (UDP)" dir=in action=allow protocol=UDP localport=53317 profile=private'

  ; Windows Explorer right-click "Send with CodeDrop" (HKCU, no admin required)
  WriteRegStr HKCU "Software\Classes\*\shell\SendWithCodeDrop" "" "Send with CodeDrop"
  WriteRegStr HKCU "Software\Classes\*\shell\SendWithCodeDrop" "Icon" "$INSTDIR\codedrop-app.exe"
  WriteRegStr HKCU "Software\Classes\*\shell\SendWithCodeDrop\command" "" '"$INSTDIR\codedrop-app.exe" --send "%1"'
  WriteRegStr HKCU "Software\Classes\Directory\shell\SendWithCodeDrop" "" "Send with CodeDrop"
  WriteRegStr HKCU "Software\Classes\Directory\shell\SendWithCodeDrop" "Icon" "$INSTDIR\codedrop-app.exe"
  WriteRegStr HKCU "Software\Classes\Directory\shell\SendWithCodeDrop\command" "" '"$INSTDIR\codedrop-app.exe" --send "%1"'
!macroend

!macro NSIS_HOOK_POSTUNINSTALL
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name="CodeDrop Nearby (TCP)"'
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name="CodeDrop Nearby (UDP)"'
  DeleteRegKey HKCU "Software\Classes\*\shell\SendWithCodeDrop"
  DeleteRegKey HKCU "Software\Classes\Directory\shell\SendWithCodeDrop"
!macroend
