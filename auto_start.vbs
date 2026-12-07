Set WshShell = CreateObject("WScript.Shell")  
WshShell.CurrentDirectory = "C:\Users\robot\agrisense-dashboard"  
WshShell.Run "cmd /c start_agrisense.bat", 0, False  
