from reportlab.lib import colors
from reportlab.lib.styles import getSampleStyleSheet,ParagraphStyle
from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import letter
from reportlab.platypus import SimpleDocTemplate,Paragraph,Spacer,Table,TableStyle,Image,PageBreak
from pathlib import Path
from PIL import Image as PIL
import json
import sys
out=Path(sys.argv[1] if len(sys.argv)>1 else 'GRR_Person3_Validation_Report.pdf')
styles=getSampleStyleSheet()
navy=colors.HexColor('#17314B');teal=colors.HexColor('#087B79');muted=colors.HexColor('#40566A')
styles.add(ParagraphStyle(name='TitleGRR',fontName='Helvetica-Bold',fontSize=26,leading=30,textColor=navy,spaceAfter=12))
styles.add(ParagraphStyle(name='HGRR',fontName='Helvetica-Bold',fontSize=16,leading=19,textColor=navy,spaceBefore=10,spaceAfter=8))
styles.add(ParagraphStyle(name='BGRR',fontName='Helvetica',fontSize=10.5,leading=15,textColor=navy,spaceAfter=7))
styles.add(ParagraphStyle(name='SmallGRR',fontName='Helvetica',fontSize=9,leading=12,textColor=muted,spaceAfter=6))
story=[]
def p(t,style='BGRR'):story.append(Paragraph(t,styles[style]))
def h(t):p(t,'HGRR')
def table(rows,widths):
    t=Table([[Paragraph(str(x),styles['SmallGRR']) for x in r] for r in rows],colWidths=widths,repeatRows=1)
    t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#D8EAE9')),('ROWBACKGROUNDS',(0,1),(-1,-1),[colors.white,colors.HexColor('#F2F6F8')]),('VALIGN',(0,0),(-1,-1),'TOP'),('TOPPADDING',(0,0),(-1,-1),7),('BOTTOMPADDING',(0,0),(-1,-1),7),('LINEBELOW',(0,0),(-1,0),.7,teal)]))
    story.append(t);story.append(Spacer(1,10))
def new():story.append(PageBreak())
p('GLOBAL RISK RADAR / PERSON 3','SmallGRR')
p('Independent maritime traffic validation','TitleGRR')
p('Abhishek Muhuri | December 12, 2026','SmallGRR')
p('<b>Draft for team review - real traffic results, risk scores pending.</b>')
h('Executive finding')
p('Independent maritime traffic data can establish candidate disruptions without using GDELT-derived risk outcomes. The frozen retrospective PortWatch release contains 117,819 daily observations for 53 selected and descriptive assets. Under the proposed traffic-only rule, 41 episodes have 2024 onsets. This is not evidence that the risk model predicted 41 incidents.')
table([['Verified measure','Observed result'],['March 25-26 dry run','4,198 records (4,142 ports; 56 chokepoints)'],['Historical coverage','2019-01-01 to 2025-02-01 exclusive; 53 assets; 117,819 records'],['Primary cohort','48 assets (20 ports, 28 chokepoints)'],['Traffic-eligible 2024 asset-days','17,219 / 17,568 (98.0%)'],['Traffic-defined 2024 episodes','41 (21 port; 20 chokepoint); 1 right-censored recovery'],['Real warning recall, false-alert fraction, lead time','Not estimable: no reviewed score release']], [240,276])
h('Scope distinction')
p('The formal 2024 Bronze release supersedes the archived March pilot: 366 evaluation dates, 364 complete, with partial July 3 and September 1. Person 1 reported 452,939,604 Bronze rows across evaluation, warm-up and Baltimore GKG, not just the 2024 evaluation. No independent Person 3 HDFS read was performed. Original 2022-2024 evaluation remains broader than formal data.')
p('Evidence: role_a/COVERAGE.md; reports/person3/pilot/manifest.json; real-labels/summary.json. Source: IMF PortWatch / UN Global Platform.','SmallGRR')
new()
p('DATA AND METHODS','SmallGRR');p('From traffic to independent labels','TitleGRR')
h('Data audit and fixed cohort')
p('Official IMF PortWatch daily port calls and chokepoint transit counts are different modes. Asset registry: 2,071 ports and 28 chokepoints. The planned 2021 criterion is at least 330 valid days and valid WGS84 coordinates. Rank ports by average daily calls, break ties by ID, include all eligible chokepoints. No held-out scores informed selection. All 53 downloaded 2021 aggregates matched raw histories; 106 overlapping pilot values matched.')
p('The historical snapshot is complete for 53 assets, not all 2,099 assets over six years. No omitted dates or provider nulls occurred for the 53; 2,483 true zeros were retained. Current provider data can be revised: historical traffic vintage is retrospective.')
h('Independent disruption rule')
table([['Step','Definition'],['1. Daily inputs','q7 = 7-day trailing mean including d; b90 = preceding 90-day raw median; yoy7 = matching 7 days one year earlier'],['2. Qualify','All required values present, references positive; q7 &lt; 0.70 × b90 and q7 &lt; yoy7'],['3. Episode','3 consecutive qualifying days; onset first day, confirmation third. 7 valid nonqualifying days to close. Unknowns break runs.'],['4. Mapping and exposure','H3 resolution 4; radius 150 km; exponential decay scale 50 km. 2,129 asset-cell pairs. Min 2 cells and 20% weight coverage.'],['5. Alert matching','Strict exposure crossing of prior-only P98, next-day 00:15 UTC or later source availability. Earliest one-to-one alert within 30 days before onset. Same-day concurrent.']], [120,396])
p('P02 approval of proposed defaults pending. Twelve reference tests passed; the fixture’s 11-day warning interval was deliberately synthetic and not a measured outcome.','SmallGRR')
new()
p('DESCRIPTIVE CASES / TRAFFIC ONLY','SmallGRR');p('Baltimore and Red Sea','TitleGRR')
for ident,caption in [('baltimore','Baltimore (port103): March 28 onset, March 30 confirmation; q7 was 42.9% below b90 at onset. No risk-score or threshold overlay is available.'),('red-sea','Bab el-Mandeb (chokepoint4): January 1 onset, January 3 confirmation; 34.1% below b90 at onset. No early-warning claim can be made.')]:
 path=Path('reports/person3/cases')/(ident+'.png');im=PIL.open(path);w,hx=im.size
 story.append(Image(str(path),width=500,height=500*hx/w));p(caption)
p('Source: official PortWatch historical snapshot; case JSON, CSV and PNG generated by grr.validation.cases. Dates are algorithmic labels, not independent incident-start observations.','SmallGRR')
new()
p('DESCRIPTIVE CASES / TRAFFIC ONLY','SmallGRR');p('Black Sea','TitleGRR')
path=Path('reports/person3/cases/black-sea.png');im=PIL.open(path);w,hx=im.size
story.append(Image(str(path),width=500,height=500*hx/w));p('Odessa (port843) onset February 26 and confirmation February 28, 2022. Bosporus (chokepoint3) onset March 10 and confirmation March 12. Novorossiysk (port833) did not qualify. This is a descriptive window outside the formal 2024 evaluation; formal core begins June 28, 2022. No score or GKG comparison available.')
p('Source: IMF PortWatch / UN Global Platform; cases/black-sea.json.','SmallGRR')
new()
p('DESCRIPTIVE CASES / TRAFFIC ONLY','SmallGRR');p('East and Gulf Coast','TitleGRR')
path=Path('reports/person3/cases/east-gulf-strike.png');im=PIL.open(path);w,hx=im.size
story.append(Image(str(path),width=500,height=500*hx/w));p('Savannah (port1170) onset October 1 and confirmation October 3, 2024. Houston (port481) did not qualify under the frozen smoothing rule. The negative case is preserved rather than using different parameters to force a label.')
h('Limits and next integration')
p('The four packets demonstrate independently computed traffic labels, not causal attribution or warning performance. The 4-versus-5-signal comparison, exposure and thresholds, matched recall, false-alert fraction, lead-time estimates and comparative benchmark metrics are unreported.')
p('Person 2 must supply an as-published daily risk release, including warm-up, score availability, cell/model/version identifiers, and variants. Team scientific review and the dashboard/benchmark handoff (Person 4) must precede final claims.')
p('Source: IMF PortWatch / UN Global Platform; cases/east-gulf-strike.json; contracts/person3-validation-v1.md.','SmallGRR')
def footer(canvas,doc):
 canvas.setStrokeColor(teal);canvas.line(48,43,564,43)
 canvas.setFont('Helvetica',8);canvas.setFillColor(muted);canvas.drawString(48,29,'Global Risk Radar | Person 3 | Draft for team review');canvas.drawRightString(564,29,str(doc.page))
doc=SimpleDocTemplate(str(out),pagesize=letter,rightMargin=48,leftMargin=48,topMargin=45,bottomMargin=55)
doc.build(story,onFirstPage=footer,onLaterPages=footer)
