# green2blue

green2blue moves your texts from an Android phone to an iPhone, with group chats, pictures and videos. They appear in Messages with their old dates. It works on your own computer and sends nothing to anybody.

![The green2blue window](docs/window.png)

## Download

- **[Download for Mac](https://github.com/discordwell/green2blue/releases/latest/download/green2blue-mac.dmg)** (macOS 11 or newer)
- **[Download for Windows](https://github.com/discordwell/green2blue/releases/latest/download/green2blue-windows-setup.exe)** (Windows 10 or 11)

## Open it the first time

Your computer will object, because green2blue has no paid certificate from Apple or Microsoft. You do this once for each version.

**Mac**

1. Open the download and drag green2blue onto the Applications folder.
2. Open green2blue in Applications. When the Mac says **Not Opened**, click **Done**.
3. Open the Apple menu, **System Settings**, **Privacy & Security**. Scroll down and click **Open Anyway**.
4. Click **Open Anyway** again and type the password of your Mac.

**Windows**

1. If the browser holds the download back, click the three dots next to it, then **Keep**, **Show more**, **Keep anyway**.
2. Open the download. When **Windows protected your PC** appears, click **More info**, then **Run anyway**.
3. Click **Install**, then **Finish**.

## Move your texts

1. **On the Android phone:** install [SMS Import / Export](https://f-droid.org/packages/com.github.tmo1.sms_ie/), export your messages and copy the file to your computer.
2. **With the iPhone:** connect it to the computer. In Finder on a Mac, or Apple Devices or iTunes on Windows, turn on **Encrypt local backup**, choose a password and click **Back Up Now**. The restore in step 4 sets the iPhone back to this moment, so do the steps in one go.
3. **In green2blue:** choose the file and the backup. If you change your mind, green2blue puts the backup back as it was.
4. **With the iPhone again:** turn off **Find My iPhone** in its settings, then click **Restore Backup** on the computer.

---

## If something does not work

**The Mac does not let green2blue read the backup.** Open System Settings, Privacy & Security, **Full Disk Access**, and turn green2blue on. After an update of green2blue you may have to remove it from that list with the minus button and add it again.

**Windows says that Smart App Control blocked green2blue.** There is no button to go on. Use another computer for the move. You can also turn Smart App Control off in Windows Security, under App & browser control. Then it is off for every program, and a Windows 11 without the updates of 2026 cannot turn it on again.

**green2blue finds no backup.** Make one first, as in step 2 above.

**The password is wrong.** It is the password you chose for the backup in Finder, Apple Devices or iTunes. It is not the one of your Apple Account.

**The messages disappear after the restore.** Messages in iCloud removes them. Do not turn it on right after the restore.

**green2blue had to stop.** The message names a file, `green2blue.log`. Open an [issue](https://github.com/discordwell/green2blue/issues) and say what is in it. Look through it first, because it can contain phone numbers.

## The command line

Everything also works in a terminal, and some things only there: looking through an export and thinning it out, merging the histories of two phones, and iPhones connected by cable. See [docs/CLI.md](docs/CLI.md).

## Development

```bash
git clone https://github.com/discordwell/green2blue.git
cd green2blue
pip install -e ".[dev]"
pytest
green2blue --demo   # the window with an invented phone, nothing real is touched
```

[ARCHITECTURE.md](ARCHITECTURE.md) explains how it works and how the downloads are built. [docs/SIGNING.md](docs/SIGNING.md) says what it takes to sign them.

## License

MIT

## Acknowledgements

Huge thank you to Leo Gao for commissioning and funding this project!
