/**
 * The scheduled tasks of Noli's background service on Windows: the server's, upstream's definition
 * without its launcher, and the one that updates it. Task Scheduler keeps the task itself, so no
 * file of ours describes it.
 */
export const windowsTaskName = (userSid: string, taskPrefix: "Noli" | "Noli Canary" = "Noli") =>
  `${taskPrefix} server ${userSid}`;
export const windowsUpdateTaskName = (
  userSid: string,
  taskPrefix: "Noli" | "Noli Canary" = "Noli",
) => `${taskPrefix} update ${userSid}`;

const escapeXmlText = (value: string) =>
  value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

/** A Windows path or version holds no `"`, but a backslash before the closing one would escape it. */
const quoteArgument = (value: string) =>
  /^[\w.=+-]+$/.test(value) ? value : `"${value.replace(/\\+$/, "$&$&")}"`;

// Starts the server at sign-in and within a minute of it stopping.
const serverTriggers = (userSid: string) => [
  `  <Triggers>`,
  `    <LogonTrigger>`,
  `      <UserId>${userSid}</UserId>`,
  `    </LogonTrigger>`,
  `    <TimeTrigger>`,
  `      <StartBoundary>2000-01-01T00:00:00</StartBoundary>`,
  `      <Repetition>`,
  `        <Interval>PT1M</Interval>`,
  `      </Repetition>`,
  `    </TimeTrigger>`,
  `  </Triggers>`,
];

const taskArguments = (executablePath: string, args: ReadonlyArray<string>) =>
  `<Arguments>${escapeXmlText(["--headless", executablePath, ...args].map(quoteArgument).join(" "))}</Arguments>`;

/** Whether a registered definition, as `schtasks /Query /XML` prints it, is enabled and runs this program. */
export const windowsTaskRuns = (
  definition: string,
  executablePath: string,
  args: ReadonlyArray<string>,
) =>
  definition.includes(taskArguments(executablePath, args)) &&
  !definition.includes("<Enabled>false</Enabled>");

// conhost hides the console window, but reports exit code 0, so restart-on-failure never fires: the
// repeating trigger starts a stopped server within a minute instead. LeastPrivilege keeps an
// administrator's server unelevated, as Noli Mesh requires. Priority 5 is normal; the default is lower.
export const renderWindowsTask = (input: {
  readonly description: string;
  readonly userSid: string;
  readonly conhostPath: string;
  readonly executablePath: string;
  readonly args: ReadonlyArray<string>;
  readonly homeDir: string;
  /** `once` runs only when it is told to. */
  readonly starts: "always" | "once";
}) =>
  [
    `<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">`,
    `  <RegistrationInfo>`,
    `    <Description>${escapeXmlText(input.description)}</Description>`,
    `  </RegistrationInfo>`,
    ...(input.starts === "always" ? serverTriggers(input.userSid) : []),
    `  <Principals>`,
    `    <Principal id="Author">`,
    `      <UserId>${input.userSid}</UserId>`,
    `      <LogonType>InteractiveToken</LogonType>`,
    `      <RunLevel>LeastPrivilege</RunLevel>`,
    `    </Principal>`,
    `  </Principals>`,
    `  <Settings>`,
    `    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>`,
    `    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>`,
    `    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>`,
    `    <ExecutionTimeLimit>PT0S</ExecutionTimeLimit>`,
    `    <Priority>5</Priority>`,
    `  </Settings>`,
    `  <Actions Context="Author">`,
    `    <Exec>`,
    `      <Command>${escapeXmlText(input.conhostPath)}</Command>`,
    `      ${taskArguments(input.executablePath, input.args)}`,
    `      <WorkingDirectory>${escapeXmlText(input.homeDir)}</WorkingDirectory>`,
    `    </Exec>`,
    `  </Actions>`,
    `</Task>`,
    ``,
  ].join("\r\n");

/** schtasks reads undeclared UTF-8 with the ANSI code page; UTF-16LE with a BOM is read as is. */
export const encodeWindowsTask = (xml: string): Uint8Array =>
  Buffer.from(`\uFEFF${xml}`, "utf16le");

/** The numbers `Get-ScheduledTask` gives a task's state; `schtasks` prints them translated. */
export const WINDOWS_TASK_DISABLED = "1";
export const WINDOWS_TASK_RUNNING = "4";

/** Single quotes only: Windows argument quoting would escape double quotes for PowerShell's parser. */
export const windowsTaskStateScript = (taskName: string) =>
  `[int](Get-ScheduledTask -TaskPath '\\' -TaskName '${taskName}' -ErrorAction Stop).State`;
