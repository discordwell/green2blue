; Makes green2blue-windows-setup.exe from the folder dist\green2blue.
;   ISCC.exe /DAppVersion=0.1.3 installer\windows.iss

#ifndef AppVersion
  #error Give the version: ISCC.exe /DAppVersion=0.1.3 installer\windows.iss
#endif

[Setup]
; Never change the AppId. An update finds the installed version by it.
AppId={{4DC8B00B-0CE2-494B-A4B9-32E779949CC4}
AppName=green2blue
AppVersion={#AppVersion}
AppVerName=green2blue {#AppVersion}
AppPublisher=green2blue
AppPublisherURL=https://github.com/discordwell/green2blue
VersionInfoVersion={#AppVersion}
; For this user only, so Windows does not ask for an administrator.
PrivilegesRequired=lowest
DefaultDirName={autopf}\green2blue
DisableDirPage=yes
DisableProgramGroupPage=yes
ArchitecturesAllowed=x64compatible
ArchitecturesInstallIn64BitMode=x64compatible
MinVersion=10.0
WizardStyle=modern
SetupIconFile=green2blue.ico
UninstallDisplayIcon={app}\green2blue.exe
OutputDir=..\dist
OutputBaseFilename=green2blue-windows-setup

[InstallDelete]
; What an older version left behind would be mixed with the new one.
Type: filesandordirs; Name: "{app}\_internal"

[Files]
Source: "..\dist\green2blue\*"; DestDir: "{app}"; Flags: recursesubdirs ignoreversion

[Icons]
Name: "{autoprograms}\green2blue"; Filename: "{app}\green2blue.exe"
Name: "{autodesktop}\green2blue"; Filename: "{app}\green2blue.exe"

[Run]
Filename: "{app}\green2blue.exe"; Description: "Open green2blue now"; Flags: postinstall nowait skipifsilent
