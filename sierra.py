"""
conda create -n sierra pandas python=3.14 python-gil
conda activate sierra
python3 -m pip install mido
python3 -m pip install python-rtmidi


conda activate sierra
python -i sierra.py
"""

from midi import Device
from midi import DeviceNotActive
from midi import NoDeviceActive
from midi import NoteManager
from midi import mido
import pandas as pd
import numpy as np
import time
import logging
import sys

log   = None    # log instance 
tammy = None    # mido device port will be stored here. var name vestigial but treasured.
data  = None    # processed snotel data will be stored here
rep   = None    # properties characterizing map from `data` to MIDI range, ie, the representation


# config ------
csv_default = 'sierra-prep-elev.csv'    # if no particular data file is requested, load this one
                                        # 'sierra-prep.csv', 'sierra-prep-elev.csv'
year_range = [2014, 2019]

map_mode_default = "power"              # log, linear, power, sigmoid (affects water data only)

elev_rest           = 4         # ms, step time between feet of elevation
section_rest        = 6000      # ms, rest time between sections
start_elevation_ft  = 10100     # imaginary elevation at which playhead begins (= leading silence)

cc_control          = 80        # which control element to link with temperature metric (Animoog: 80; OP-1: 1, but unused)
cc_range            = [0, 80]   # bound the control value range [note: > 80 == very high notes produce low artifacts & resonances (animoog)]

notes = {   # note @ lowest permitted octave (to simplify metric mapping); Animoog is weird: C2 = 60
    'C':    36,
    'D':    38,
    'F':    41,
    'G':    43,
    'A':    45 
}
octave_step = 12        # notes per octave
octave_range = [0, 4]   # data map should span these octaves

note_duration_range = [3000, 11_500]        # ms
note_velocity_range = [15, 127]             # note: Animoog has an additional range-scaling parameter (currently @ ~50%) [OP-1 doesn't utilize velocity]

pwr_alpha = 1       # scaling constant
pwr_power = -0.05   # exponent
sig_alpha = 10.0    # rec. 4-6
sig_mid   = 3680.0  # midpoint for centering sigmoid ramp (ref: water geomean is 3680.0)
    # def geomean(series = data.water_mm_sum): np.exp(np.mean(np.log(series + 0.01))) 
    # data.sort_values(by=['longitude_group','year','elevation_ft']).to_csv("exam-geomean-a10.csv")

def setup(csv_name = None, debug = True):
    global log

    handler_console = logging.StreamHandler(sys.stdout)
    handler_console.setLevel(logging.INFO)

    handler_file = logging.FileHandler(filename = 'sierra.log', mode = 'a')
 
    logging.basicConfig(
        level   = logging.DEBUG if debug else logging.INFO,
        format  = "%(asctime)s %(levelname)s: %(message)s",
        handlers = [handler_console, handler_file]
    )

    log = logging.getLogger('sierra')
    log.info('\n\n\nNew session\n')

    load_data(csv_name)
    make_map()
    connect_tammy()

def connect_tammy():
    global tammy
    
    if tammy is None:
        try:
            dev_name = Device.first_device()
            tammy = Device(dev_name)
            log.info(f'MIDI device {dev_name} connected.')
        except DeviceNotActive:
            log.warning(f"MIDI device \'{dev_name}\' not active.")
        except NoDeviceActive:
            log.warning(f"No MIDI devices currently active.")
    else:
        log.info(f'Device {tammy.name} already connected.')

def interrupt_cleanup():
    if tammy is not None:
        tammy.panic()

def load_data(csv_name = None):
    global data

    if csv_name is None:
        csv_name = csv_default

    # always load fresh (even if it may be the same version of the same file)
    data = pd.read_csv(
        csv_name,
        dtype = { "water_mm_sum": float }   # convert here (before float-dependent math later)
    )

def make_map():
    global rep, data

    palette = make_note_palette()

    data = data.assign(
        water_log = np.log(data['water_mm_sum'] + 0.01),
        water_pwr = pwr_alpha * (data['water_mm_sum'] ** pwr_power),
        # sigmoid is entangled with the scale map, so it happens later

        temp_c    = data['temp_c_max']      # pick one temp stat to be THE temp metric in the score
    )
    
    rep = {
        'note_palette': palette,
        'note_i_max':   len(palette),

        'water_min':        data['water_mm_sum'].min(),
        'water_max':        data['water_mm_sum'].max(),

        'water_log_min':    data['water_log'].min(),
        'water_log_max':    data['water_log'].max(),

        'water_pwr_min':    data['water_pwr'].min(),
        'water_pwr_max':    data['water_pwr'].max(),

        'temp_min':     data['temp_c'].min(),
        'temp_max':     data['temp_c'].max()
    }

    rep.update({
        'water_delta':      rep['water_max']     - rep['water_min'],
        'water_log_delta':  rep['water_log_max'] - rep['water_log_min'],
        'water_pwr_delta':  rep['water_pwr_max'] - rep['water_pwr_min'],

        'temp_delta':       rep['temp_max']  - rep['temp_min'],

        'duration_delta':   note_duration_range[1] - note_duration_range[0],
        'velocity_delta':   note_velocity_range[1] - note_velocity_range[0],
        'control_delta':    cc_range[1] - cc_range[0]
    })

    data['linear_note_i'] = (
        (rep['water_delta'] -                               # invert
            (data.water_mm_sum - rep['water_min']) ) /      # offset
        rep['water_delta'] *                                # unit normalize
        rep['note_i_max']                                   # expand (map to palette)
    ).astype(int)

    data['log_note_i'] = (
        (rep['water_log_delta'] -                           # invert
            (data.water_log - rep['water_log_min']) ) /     # offset
        rep['water_log_delta'] *                            # unit normalize
        rep['note_i_max']                                   # expand (map to palette)
    ).astype(int)

    data['pwr_note_i'] = (
        (data.water_pwr - rep['water_pwr_min']) /           # offset
        rep['water_pwr_delta'] *                            # unit normalize
        rep['note_i_max']                                   # expand (map to palette)
    ).astype(int)

    sig_gain = sig_alpha / rep['water_delta']               # scale gain relative to dist.
    data['water_sig'] = (1.0 / (1.0 + np.exp(-(             # sigmoid
        sig_gain *                                          # adjust curve "steepness"
        (data.water_mm_sum - sig_mid)                       # offset / move midpoint of curve
    ))))

    rep.update({
        'water_sig_min': data['water_sig'].min(),
        'water_sig_max': data['water_sig'].max()
    })
    rep.update({
        'water_sig_del': rep['water_sig_max'] - rep['water_sig_min']
    })
    data['water_sig_resc'] = (
        (data['water_sig'] - rep['water_sig_min']) / rep['water_sig_del']
    )
        # ^ technically rescaling should explicitly select min/max in the
        # _original_ domain (ie, not that of the transform), but in this case
        # the value of the output maps directly, so we can cheat
    data['sig_note_i'] = (
        (1.0 - data.water_sig_resc) *                       # invert
        rep['note_i_max']                                   # expand (map to palette)
    ).astype(int)


def make_note_palette():
    """
    the scale is arbitrary, and the octave range is constrained. this
    function pre-generates an ordered set of allowed notes, the indexes
    of which are the targets of a data column map
    """
    palette = []

    for note in notes.values():
        for octave_i in range(octave_range[0], octave_range[1]):
            nt = note + (octave_i * octave_step)
            palette.append(nt)

    palette.sort()

    return palette

class UnrecognizedMap(Exception): pass

def station_to_midi(st, map_mode = None):
    """ 
    the logic to map the observation values to synthesizer parameters.
    this is arbitrary, experimental, expressing, and the entire point.
    """
    log.debug(f'\n{st}')

    if map_mode is None:
        map_mode = map_mode_default


    # chose the note mapping
    if (map_mode == "log"):
        note_i = st.log_note_i

    elif (map_mode == "linear"):
        note_i = st.linear_note_i

    elif (map_mode == 'power'):
        note_i = st.pwr_note_i

    else:
        raise UnrecognizedMap
        
    note_i = int(note_i)

    cc_val = int(
        (st.temp_c - rep['temp_min']) /     # offset
        rep['temp_delta'] *                 # unit normalize
        rep['control_delta'] +              # expand (CC range)
        cc_range[0]                         # offset
    )


    # correlate other sounding properties to the note
    velocity = int(
        (rep['note_i_max'] - note_i) /      # invert
        rep['note_i_max'] *                 # unit normalize
        rep['velocity_delta'] +             # scale
        note_velocity_range[0]              # offset
    )
    dur = int(
        (rep['note_i_max'] - note_i) /      # invert
        rep['note_i_max'] *                 # unit normalize
        rep['duration_delta'] +             # scale
        note_duration_range[0]              # offset
    )


    output_values = {
        'note':     rep['note_palette'][ note_i ], 
        'velocity': velocity, 
        'note_dur': dur,                        # ms

        'cc':       cc_control,                 # fixed parameter, but future-flexible
        'cc_val':   cc_val
    }

    log.debug(f'\n{output_values}\n')

    return output_values

def start(longitude_group, elev_rest = elev_rest, map_mode = None):
    try:
        play_group(longitude_group, elev_rest, map_mode)
    except KeyboardInterrupt:
        interrupt_cleanup()

def play_group(longitude_group, elev_rest, map_mode):

    if map_mode is None:
        map_mode = map_mode_default

    score = NoteManager("sierra", tammy)

    voice_data = data.query(f'longitude_group == {longitude_group}')
    log.info(f'Loaded longitude_group {longitude_group} ({len(voice_data)} obs)')

    for year in range(year_range[0], year_range[1] + 1, 1):

        section = voice_data.query(f'year == {year}')
        section_n = len(section)
        log.info(f'Loaded year {year} ({section_n} obs) --------------------------------------')

        # the inner playback loop(s) are engineered naively (ie, respective of
        # loop conclusion vs. strict global metronome, and inefficiently WRT
        # typical pythonic loops, but this is to solve for a) _compositional_
        # requirements, and b) simplicity (not strict time correctness; small
        # wiggle is ok)

        next_station_i = 0

        for elev_playhead in range(start_elevation_ft, 0, -1):
            # log.debug(f'elev_playhead: {elev_playhead}')

            # note: depending on the input file, "station" might mean "elevation_group",
            # which has already been implicitly summarized

            if (next_station_i <= (section_n - 1) and 
                section.iloc[next_station_i].elevation_ft >= elev_playhead):
                
                ev = station_to_midi( section.iloc[next_station_i], map_mode )
                tammy.cc(ev['cc'], ev['cc_val'])
                score.sound_note(ev['note'], ev['velocity'], ev['note_dur'])

                next_station_i = next_station_i + 1

            time.sleep(elev_rest / 1000)
            score.elapse_events(time.time())

        score.wipe_off()    # just in case
        log.info('Resting between years...')
        time.sleep(section_rest / 1000)

    log.info(f'Completed run (longitude_group {longitude_group})')

setup()
print('To run, call start(longitude_group = X)')
