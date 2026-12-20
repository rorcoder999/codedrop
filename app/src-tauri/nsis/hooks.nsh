!macro NSIS_HOOK_POSTINSTALL
  ; Allow LocalSend / Nearby discovery & HTTPS transfer on Private networks (TCP/UDP 53317)
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name="CodeDrop Nearby (TCP)"'
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name="CodeDrop Nearby (UDP)"'
  nsExec::ExecToLog 'netsh advfirewall firewall add rule name="CodeDrop Nearby (TCP)" dir=in action=allow protocol=TCP localport=53317 profile=private'
  nsExec::ExecToLog 'netsh advfirewall firewall add rule name="CodeDrop Nearby (UDP)" dir=in action=allow protocol=UDP localport=53317 profile=private'
!macroend

!macro NSIS_HOOK_POSTUNINSTALL
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name="CodeDrop Nearby (TCP)"'
  nsExec::ExecToLog 'netsh advfirewall firewall delete rule name="CodeDrop Nearby (UDP)"'
!macroend
