# After editing files in the algo package: stop everything, forget the modules, load them again.
import algo
algo.reload()

import algo                                                         # noqa: E402  (fresh copy)
app = algo.connect(globals(), market="NSE")
# ...then run 01_day.py again and start each strategy with algo_start("<section>")
