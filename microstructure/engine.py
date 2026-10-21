from detection_common.runtime import parser, run
from microstructure.model import Config, Detector
from detection_common.clusters import Cluster, find_same_price_size_clusters


def main():
    p = parser('Independent microstructure cluster detector')
    p.add_argument('--profile',choices=['absorption','split'],default='absorption')
    p.add_argument('--window-ms',type=float)
    p.add_argument('--min-count',type=int,default=5)
    p.add_argument('--min-size',type=int,default=1)
    p.add_argument('--confirm-count',type=int)
    args = p.parse_args()
    window = args.window_ms if args.window_ms is not None else (50 if args.profile == 'split' else 3000)
    confirm = args.confirm_count if args.confirm_count is not None else args.min_count + 1
    if window <= 0 or args.min_count < 2 or args.min_size < 1 or confirm < args.min_count \
            or (args.profile == 'split' and args.min_count > 10):
        p.error('Invalid profile thresholds')
    run(Detector(Config(args.profile,window,args.min_count,args.min_size,confirm)),args)


if __name__ == '__main__':
    main()
