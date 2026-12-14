# dashboard

The Power BI report for the pipeline: live machine status, alerts, and sensor analytics, read from the
four tables in the Fabric Lakehouse.

| File | What it is |
|---|---|
| `IoT Project.pbix` | The report, built in Power BI Desktop. Four pages, 1920 x 1080, each page set to fit to page |
| `Home.png` | Screenshot of the Home page |
| `Fleet Overview.png` | Screenshot of the Fleet Overview page |
| `Sensor Analytics.png` | Screenshot of the Sensor Analytics page |
| `Machine Detail.png` | Screenshot of the Machine Details page |

The screenshots were taken on 12 December 2026 at 16:24 against a running pipeline. The numbers in them
(52,438 clean events, 380 alerts, 821 rejected messages) are a snapshot of that run, not a fixed target.

## Where the data comes from

Power BI reads the **Lakehouse SQL analytics endpoint** of the Fabric workspace that the notebook writes
to. Nothing in this folder holds the connection string; it is inside the `.pbix`.

The semantic model in the file has these tables:

| Table | Source | Used for |
|---|---|---|
| `clean_events` | Lakehouse | Latest reading per machine, active machines, KPI cards |
| `alerts` | Lakehouse | Alert counts, alert share by sensor, the machine and sensor slicers |
| `agg_1min` | Lakehouse | Averages, minimums and maximums behind the sensor trend and the distance-to-limit bars |
| `rejected_events` | Lakehouse | The rejected-events KPI, the pipeline-health number |
| `DimDevice`, `sensor_thresholds` | In the model, not one of the four pipeline tables | The device list and the limits behind the "distance to limit" bars |
| `HTML Measures`, `SensorList`, `PageTitles` | In the model, DAX | Tables built in the model that hold the measures and lists the visuals read |

There are no native charts on any page. Every panel is drawn by the **HTML Content** custom visual
(Daniel Marsh-Patrick, version 2.0.0.0), which renders a DAX measure that returns HTML. That is why the
visuals look like a dashboard and not like default Power BI: the layout, the bars, the badges and the
colour scale are all produced as markup by measures in `HTML Measures`. The two slicers
(`SensorList[Sensor]`, `alerts[device_id]`) are the advanced slicer visual.

Consequence worth knowing: a page is only as correct as its measures. Opening the file on a machine
without the HTML Content visual shows empty boxes until Power BI Desktop fetches the visual from
AppSource, which needs a network connection the first time.

## Pages

| Page | What it shows |
|---|---|
| **Home** | The landing page: the project title, one line on what the portal does, and three cards that navigate to the other pages |
| **Fleet Overview** | Four KPI cards (active machines, clean events, total alerts with the critical count, rejected events), alert share by sensor, alerts by machine as stacked critical and warning bars, and a telemetry snapshot table per machine: status, latest event time, sensor and severity. This page refreshes itself every 30 seconds |
| **Sensor Analytics** | One sensor at a time, chosen from a slicer across the top: average, peak, lowest value and alert count for that sensor, a bar per machine with its average and peak, a 30-minute trend of the 1-minute aggregate with the min-max band, an alert summary split critical and warning, and the latest alerts for that sensor |
| **Machine Details** | One machine at a time, chosen from a slicer across the top: status, alert count with the critical and warning split, last reading time, the sensor closest to its limit as a percentage, a distance-to-warning-limit bar per sensor, alert share by sensor for that machine, and its latest alerts |

The page is called `Machine Details` inside the report; the screenshot in this folder is
`Machine Detail.png`.

## How to open it

1. Power BI Desktop, signed in with the account that can see the Fabric workspace.
2. Open `IoT Project.pbix`. Let it load the HTML Content visual from AppSource if it asks.
3. **Transform data > Data source settings**: point the Lakehouse connection at your own workspace's
   SQL analytics endpoint, then **Refresh**.
4. The pages need data in the tables to show anything. Start the simulator and the notebook first; the
   Fleet Overview KPI cards read `clean_events`, `alerts` and `rejected_events` directly, so they fill
   within one batch, while the sensor trend reads `agg_1min` and starts about two minutes later.

## Known limitations

- Only the Fleet Overview page has automatic page refresh (every 30 seconds). The other three pages show
  data as of the last refresh; press Refresh to update them.
- The report reads the Lakehouse through the SQL analytics endpoint, so it needs the Fabric capacity to
  be alive. When the trial capacity ends, the report has no source.
- The numbers on a page are a moment in the run. Nothing on the report says how old the newest reading
  is except the "latest telemetry" box in the header, which comes from `clean_events`.
- The report is a `.pbix`, not a `.pbit`. It carries a saved model and the last refreshed data with it;
  it does not carry a reusable template or a parameterised connection.
