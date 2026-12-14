"""Render D07 evidence from the exported CSV files. Usage: python3 plot_d07.py <directory>"""
from pathlib import Path
import csv
from datetime import datetime
import math
import sys
import matplotlib
matplotlib.use('Agg')
from matplotlib import pyplot as plt
from matplotlib.ticker import MaxNLocator

def read(path):
    with path.open(newline='') as f:
        return list(csv.DictReader(f))

def seconds(t):
    return datetime.fromisoformat(t).timestamp()

def staircase(ax,times,stop,x0,color,name):
    vals=sorted(t-x0 for t in times)
    ax.step([0]+vals+[stop],[0]+list(range(1,len(vals)+1))+[len(vals)],
            label=name,color=color,where='post',lw=2.0)

def report(path):
    runs=read(path/'runs.csv')
    if [r['speed_x'] for r in runs]!=['1','10','100']:
        raise ValueError('Need three ordered runs')
    plt.rcParams.update({'font.family':'DejaVu Sans','font.size':10,'text.color':'#192f40',
                         'axes.labelcolor':'#29455e','axes.edgecolor':'#d0dbe4',
                         'xtick.color':'#496076','ytick.color':'#496076'})
    fig,axs=plt.subplots(3,2,figsize=(13.8,9.5),gridspec_kw={'width_ratios':[1.55,1]})
    fig.subplots_adjust(left=.077,right=.97,top=.805,bottom=.146,hspace=.63,wspace=.25)
    fig.text(.074,.944,'D07   /   SHARED KAFKA V2                                      '+runs[0]['run_id'].rsplit('-',1)[0],
             fontsize=10,color='#087866',weight='bold')
    fig.text(.074,.891,'Replay delivery and Bronze latency',fontsize=23,weight='bold')
    fig.text(.074,.855,'Two historical source slots per run  •  400 messages each  •  One controlled consumer restart on the first 1× slot',
             fontsize=11,color='#496076')
    for ix,(r,pair) in enumerate(zip(runs,axs)):
        a,b=pair
        speed=r['speed_x']
        data=read(path/(speed+'x-records.csv'))
        if len(data)!=400 or len(set(d['record_id'] for d in data))!=400:
            raise ValueError('Unexpected input')
        lag=sorted(float(d['send_to_bronze_s']) for d in data)
        t0=seconds(data[0]['sent_utc'])
        end=max(seconds(d['checkpoint_utc']) for d in data)-t0
        for ax in (a,b):
            ax.spines[['top','right']].set_visible(False)
            ax.grid(axis='y',color='#e3eaef',lw=.8)
            ax.set_axisbelow(True)
            ax.xaxis.set_major_locator(MaxNLocator(6))
        a.set_title(f"{speed}×   {float(r['acked_msg_s']):.3f} ACK/s    ·    {float(r['consumed_msg_s']):.3f} checkpointed/s",
                    loc='left',fontsize=11,fontweight='bold',pad=7)
        staircase(a,[seconds(d['acked_utc']) for d in data],end*1.04,t0,'#1b5896','Producer ACK')
        staircase(a,[seconds(d['bronze_commit_utc']) for d in data],end*1.04,t0,'#008776','Bronze MERGE')
        staircase(a,[seconds(d['checkpoint_utc']) for d in data],end*1.04,t0,'#cd6c22','Checkpoint')
        if ix==0:
            left=seconds(data[0]['bronze_commit_utc'])-t0
            right=seconds(data[0]['checkpoint_utc'])-t0
            a.axvspan(left,right,color='#efcc8f',alpha=.35)
            a.text(right+10,75,f'{right-left:.2f} s to checkpoint',color='#955516',fontsize=9)
        a.set_xlim(0,end*1.04)
        a.set_ylim(-12,435)
        a.set_yticks([0,100,200,300,400])
        a.set_ylabel('Messages')
        b.set_title('Send to Bronze MERGE   /   seconds',loc='left',fontsize=11,fontweight='bold',pad=7)
        for j,p in enumerate([50,95,99]):
            q=lag[math.ceil(len(lag)*p/100)-1]
            if abs(q-float(r['p'+str(p)+'_s']))>1e-5:
                raise ValueError('Percentile mismatch')
            b.barh(2-j,q,height=.53,color=['#a2c0d8','#0b8075','#2a557d'][j])
            b.text(q+1.6,2-j,f'{q:.2f}',va='center',fontsize=10)
        b.set_yticks([0,1,2],['p99','p95','p50'])
    xmax=max(float(r['p99_s']) for r in runs)*1.24
    for pair in axs: pair[1].set_xlim(0,xmax)
    axs[-1,0].set_xlabel('Elapsed seconds since first send in each run')
    handles,names=axs[0,0].get_legend_handles_labels()
    fig.legend(handles,names,ncol=3,loc='lower left',bbox_to_anchor=(.067,.049),frameon=False)
    fig.text(.075,.027,'Nearest-rank percentiles. Wall-clock rates include inter-slot waits. AvailableNow includes YARN startup. Score and dashboard times are excluded.',
             color='#496076',fontsize=9.5)
    fig.savefig(path/'d07-latency.png',dpi=165)
    plt.close(fig)

if __name__=='__main__':
    report(Path(sys.argv[1]) if len(sys.argv)>1 else Path.cwd())
