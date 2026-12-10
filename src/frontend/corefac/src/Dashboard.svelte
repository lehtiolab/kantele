<script>

import { push } from 'svelte-spa-router';
import * as Plot from '@observablehq/plot';
import { closeProject, setExpiryProject } from '../../home/src/util.js'
import { flashtime } from '../../util.js'
import { postJSON, getJSON } from '../../datasets/src/funcJSON.js'
import Table from '../../home/src/Table.svelte';
import Tabs from '../../home/src/Tabs.svelte'

// Proj table
let loadedProjects = {};
$: {
    if (Object.keys(loadedProjects).length) {
      replot(plot_sort_by)
    }
}
let selectedProjs = false;
let addItem;
let notif = {errors: {}, messages: {}};

let plots;
let msplots;
let dsplots;
let plot_sort_asc = true;
let plot_sort_by = 'owner';

const sortkeys = {start: 'Start date',
  end: 'End date',
  owner: 'User',
  duration: 'Duration',
  stage: 'Current/last stage',
}
  

function showDetails(event) {
  detailsVisible = event.detail.ids;
}

const actionmap = {
  close: closeProject,
  'phase out': setExpiryProject,
}
async function doAction(action, projid, invalue_placeholder_list) {
  let pass_value = false;
  if (invalue_placeholder_list) {
    pass_value = invalue_placeholder_list[0];
  }
  await actionmap[action](projid, loadedProjects, pass_value, notif);
  loadedProjects = loadedProjects;
  updateNotif();
}

function updateNotif() {
  Object.entries(notif.errors)
    .filter(x => x[1])
    .forEach(([msg,v]) => setTimeout(function(msg) { notif.errors[msg] = 0 } , flashtime, msg));
  Object.entries(notif.messages)
    .filter(x => x[1])
    .forEach(([msg,v]) => setTimeout(function(msg) { notif.messages[msg] = 0 } , flashtime, msg));
  notif = notif;
}

function showError(error) {
  notif.errors[error] = 1;
  setTimeout(function(msg) { notif.errors[error] = 0 } , flashtime, error);
}

async function getProjDetails(projid) {
	const resp = await getJSON(`/show/project/${projid}`);
  return `
    <p><span class="has-text-weight-bold">Storage amount:</span> ${resp.stored_total_xbytes}</p>
    <p><span class="has-text-weight-bold">Owners:</span> ${resp.owners.join(', ')}</p>
    <hr>
    ${Object.entries(resp.nrstoredfiles).map(x => {return `<div>${x[1]} stored files of type ${x[0]}</div>`;}).join('')}
    <div>Instrument(s) used: <b>${resp.instruments.join(', ')}</b></div>
    `;
}
const tablefields = [
  {id: 'name', name: 'Name', type: 'str', multi: false},
  {id: 'pgroup', name: 'Type', type: 'str', multi: false},
  {id: 'dsets', name: 'Datasets', type: 'count', count: 'dset_ids', multi: false},
  {id: 'start', name: 'Registered', type: 'str', multi: false},
  {id: 'lastactive', name: 'Last active', type: 'str', multi: false},
  {id: 'actions', name: '', type: 'button', multi: true, confirm: ['close', 'phase out'], inputvalues: {'phase out': 'Expire in days (e.g. 60)'}},
];


async function replot(sortkey) {
  const url = 'dashboard/projects/'
  const active_projid = Object.entries(loadedProjects)
    .map(kv => kv[0]);
  const resp  = await postJSON(url, {proj_ids: active_projid});
  if (!resp.ok) {
    showError(resp.error);
    return;
  }

  let perProject = resp.per_proj.map(x => Object.assign(x, {
    start: new Date(x.start),
    startdset: new Date(x.startdset),
    end: new Date(x.end),
    state: x.open ? 'Open' : 'Closed',
  })); 
  perProject = perProject.map(x => Object.assign(x, {
    // Bin projects start and end by month for aggregate plot
    monthend: (parseInt(`${x.end.getFullYear()}00`) + x.end.getMonth()+1).toString(),
    monthstart: (parseInt(`${x.start.getFullYear()}00`) + x.start.getMonth()+1).toString(),
    monthstartdset: (parseInt(`${x.startdset.getFullYear()}00`) + x.startdset.getMonth()+1).toString(),
  }))
  
  const today = new Date(resp.today);
  const firstdate = new Date(resp.firstdate);

  // Sorting: switch asc / desc when pressing sort button twice
  plot_sort_asc = plot_sort_by === sortkey ? plot_sort_asc === false : plot_sort_asc;
  const sort_order = `${{true: 'a', false: 'de'}[plot_sort_asc]}scending`;
  plot_sort_by = sortkey;
  const bar_to_sort = ['owner', 'end', 'stage'].indexOf(sortkey) > -1 ? 'last' : 'first';
  let individual_proj_plot;
  let aggregate_plot;
  let aggregate_plot_proj;
  let ms_proj_plot;
  let ms_agg_plot;

  try {
    const colorscale = Plot.scale({color: {scheme: 'Observable10', domain: resp.stage_order}});
    let color = {color: {...colorscale, legend: true, opacity: 0.3}};
    individual_proj_plot = Plot.plot({
          title: 'Datasets',
          marginRight: 130,
          axis: null,
          ...color,
          x: {
                axis: "top",
                grid: true,
              },
          marks: [
                Plot.barX(perProject, {
                        x1: "start",
                        x2: "end",
                        y: "dset",
                        fill: "stage",
                        opacity: 0.3,
                        sort: {
                          y: '-data',
                          reduce: (D) => D.find((d) => d[bar_to_sort])?.[sortkey],
                          order: sort_order,
                        },
                      }),
                Plot.axisY({
                  text: (y) => perProject.find((d) => d[bar_to_sort] && d.dset === y)?.owner,
                  tickSize: 0,
                  anchor: 'right',
                  label: null,
                }),
                Plot.text(perProject, {
                  filter: (d) => d.first,
                        x: firstdate,
                        y: "dset",
                        text: 'proj',
                        textAnchor: "start",
                        dx: 5,
                      }),

                Plot.text(perProject, {
                  filter: (d) => d.first && resp.closedates[d.projid],
                    x: (d) => new Date(resp.closedates[d.projid]),
                    y: "dset",
                    //U+2705
                    text: (d) => '✅',
                    }),
                Plot.text(perProject, {
                  filter: (d) => d.first && !resp.closedates[d.projid],
                    x: (d) => today,
                    y: "dset",
                    //U+23F1
                    text: (d) => '⏳',
                    dx: -10,
                    }),
              ]
      })

  
    // Aggregate plot:
    const xlabels = {duration: 'Days',
      start: 'Month',
      end: 'Month',
      owner: null,
      stage: null,
    }
    const ylabels = {
      duration: 'Datasets (stacked)',
      start: 'Datasets',
      end: 'Datasets',
      owner: 'Datasets (stacked)',
      stage: 'Datasets',
    }
    const ylabels_proj = {
      duration: 'Projects (stacked)',
      start: 'Projects',
      end: 'Projects',
      owner: 'Projects (stacked)',
      stage: 'Projects',
    }
    // Datasets aggregates, project aggregates
    const bar_to_aggregate = sortkey === 'duration' ? 'first' : 'last';
    const stagenums = Object.fromEntries(resp.stage_order.map((x, ix) => [x, ix]));
    let agg_plotdata = perProject.filter(d => d[bar_to_aggregate]);
    if (sortkey === 'stage') {
      agg_plotdata = agg_plotdata.sort((a,b) => stagenums[a.stage] > stagenums[b.stage]);
    }


    function keepEarliest(accu, entry) {
      if (!(entry.projid in accu) || stagenums[entry.stage] < stagenums[accu[entry.projid].stage]) {
        let newentry = {};
        newentry[entry.projid] = {...entry};
        return Object.assign(accu, newentry);
      } else {
        return accu;
       }
     }
    const agg_plotdata_proj = Object.values(perProject.filter(d => d[bar_to_aggregate]).reduce(keepEarliest, {}));
    let sortkey_mod = ['stage', 'owner'].indexOf(sortkey) > -1 ? sortkey : `month${sortkey}`;
    sortkey_mod = sortkey_mod === 'monthstart' ? 'monthstartdset' : sortkey_mod;
    const rotation = ['stage', 'owner'].indexOf(sortkey) > -1 ? 0 : 90;

    let proj_agg_transform_yred = {y: 'count'};
    let ms_agg_transform_yred = {y: 'sum'};
    let agg_transform_in;
    let ms_trf;
    let agg_x;
    let agg_fx;
    let agg_fx_proj;
    let agg_y;
    let agg_y_proj;
    let agg_marks;
    let agg_marks_proj;
    let ms_agg_marks;
    let open_closed_in;

    if (sortkey !== 'duration') {
      agg_y = { label: ylabels[sortkey], grid: true };
      agg_y_proj = { label: ylabels_proj[sortkey], grid: true };
      agg_transform_in = {fx: sortkey_mod, x: 'state', fill: 'stage', opacity: 0.3};
      agg_x = {axis: null};
      agg_fx = {axis: 'bottom', tickRotate: rotation, label: xlabels[sortkey]};
      if (sortkey === 'stage') {
        const allstages = new Set(agg_plotdata.map(x => x.stage));
        const allstages_proj = new Set(agg_plotdata_proj.map(x => x.stage));
        agg_fx.domain = resp.stage_order.filter(x => allstages.has(x));
        agg_fx_proj = {...agg_fx, domain: resp.stage_order.filter(x => allstages.has(x))};
      }


      open_closed_in = {
          fx: sortkey_mod,
          x: 'state',
          text: (d) => d.open ? '⏳' : '✅',
          fontSize: 20,
          dy: -15,
      }
      agg_marks = [
        Plot.barY(agg_plotdata, Plot.groupX(proj_agg_transform_yred, agg_transform_in)),
        Plot.ruleY([0]),
        Plot.text(agg_plotdata,
          Plot.groupX(Object.assign({text: "first"}, proj_agg_transform_yred), open_closed_in),
        )
      ];

      agg_marks_proj = [
        Plot.barY(agg_plotdata_proj, Plot.groupX(proj_agg_transform_yred, agg_transform_in)),
        Plot.ruleY([0]),
        Plot.text(agg_plotdata_proj,
          Plot.groupX(Object.assign({text: "first"}, proj_agg_transform_yred), open_closed_in),
        )
      ];

      ms_trf = Object.assign(agg_transform_in, {y: 'mstime'});
      ms_agg_marks = [
        Plot.barY(agg_plotdata, Plot.groupX(ms_agg_transform_yred, ms_trf)),
        Plot.ruleY([0]),
        Plot.text(agg_plotdata,
          Plot.groupX(Object.assign({text: "first"}, ms_agg_transform_yred),
            Object.assign(open_closed_in, {y: 'mstime'})),
        ),
      ];
      
    } else if (sortkey === 'duration') {
      color = {},
      // Duration needs binning, so the aggregate plots get own code
      agg_y = { label: 'Datasets', grid: true};
      agg_y_proj = { label: 'Projects', grid: true};
      agg_transform_in = {x: {thresholds: 20, value: sortkey}, fill: 'state', opacity: 0.3};
      ms_trf = Object.assign(agg_transform_in, {y: 'mstime'});
      agg_x = {label: xlabels[sortkey]};
      agg_fx = {axis: null};
      agg_marks = [
        Plot.barY(agg_plotdata, Plot.binX(proj_agg_transform_yred, agg_transform_in)),
        Plot.ruleY([0]),
      ];
      agg_marks_proj = [
        Plot.barY(agg_plotdata_proj, Plot.binX(proj_agg_transform_yred, agg_transform_in)),
        Plot.ruleY([0]),
      ];
      ms_agg_marks = [
        Plot.barY(agg_plotdata, Plot.binX(ms_agg_transform_yred, ms_trf)),
        Plot.ruleY([0]),
      ];
    }

    aggregate_plot = Plot.plot({
      title: 'Aggregated datasets',
      ...color,
      y: agg_y,
      x: agg_x, 
      fx: agg_fx,
      marks: agg_marks,
    })
    aggregate_plot_proj = Plot.plot({
      title: 'Aggregated projects',
      ...color,
      y: agg_y_proj,
      x: agg_x, 
      fx: agg_fx_proj,
      marks: agg_marks_proj,
    })


    ms_agg_plot = Plot.plot({
      title: 'Aggregated MS time',
      marginBottom: 75,
      marginTop: 75,
      ...color,
      y: { label: 'MS time(min)', grid: true },
      x: agg_x,
      fx: agg_fx,
      marks: ms_agg_marks,
    })

    //  MS time
    ms_proj_plot = Plot.plot({
      title: 'MS time',
      marginRight: 75,
      marginLeft: 75,
      marginBottom: 20,
      ...color,
      x: {axis: "top", label: 'MS time (min)', labelAnchor: 'center', grid: true,},
          y: {axis: "left", label: sortkey },
          marks: [
                Plot.dot(perProject.filter((d) => d.last), {
                  x: "mstime",
                  y: sortkey,
                  fill: "stage",
                  stroke: "stage",
                  opacity: 0.3,
                  channels: {
                    owner: {
                    value: 'owner',
                    label: 'User',
                    },
                    proj: {
                      value: 'proj',
                      label: 'Dataset',
                    },
                  },
                  tip: {
                    format: {
                      x: true,
                      y: false,
                      owner: true,
                      proj: true,
                    },
                  }
                }),
              ]
      })


  
    if (plots && individual_proj_plot) {
      // plots is null when you switch tabs to Protocols e.g., so if(plots ...
      while (plots.firstChild) {
        plots?.lastChild?.remove();
      }
      while (msplots.firstChild) {
        msplots?.lastChild?.remove();
      }
      while (dsplots.firstChild) {
        dsplots?.lastChild?.remove();
      }
      plots?.append(individual_proj_plot);
      plots?.append(aggregate_plot_proj);
      dsplots?.append(aggregate_plot);
      msplots?.append(ms_proj_plot);
      msplots?.append(ms_agg_plot);
    }
  } catch (error) {
    console.log(error);
    showError(`Some error occurred: ${error}`);
  }
}
</script>


<Tabs tabs={['Protocols', 'Pipelines', 'Dashboard']} tabshow="Dashboard" notif={notif} />

<div class="box" id="plots">
  <h4 class="title is-4">Projects</h4>
  <span class="is-size-7">Sort and aggregate on: </span>
  {#each Object.entries(sortkeys) as [key, txt] }
  <button class={`${plot_sort_by === key ? 'is-focused' : ''} button is-small`} on:click={e => replot(key)}>{txt}</button>
  {/each}

  <div style="display: flex" bind:this={plots}></div>
  <div style="display: flex" bind:this={dsplots}></div>
  <div style="display: flex" bind:this={msplots}></div>
</div>

<Table tab="Dashboard" bind:addItem={addItem}
  bind:notif={notif}
  bind:selected={selectedProjs}
  bind:items={loadedProjects}
  fetchUrl="/show/projects"
  findUrl="/show/projects"
  show_deleted_or_q="type:cf, from:2025, to:20250801, from:202504, active:true/false/yes/no, user:username"
  defaultQ="type:cf active:true "
  getdetails={getProjDetails}
  fixedbuttons={[]}
  fields={tablefields}
  inactive={['inactive']}
  on:detailview={showDetails}
  allowedActions={Object.keys(actionmap)}
  on:rowAction={e => doAction(e.detail.action, e.detail.id, e.detail.values)}
  />
