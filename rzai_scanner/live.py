from detection_common.runtime import parser, run
from rzai_scanner.model import Config, Detector


def main():
    p = parser('RZAI four-stage TOS scanner')
    p.add_argument('--stage1-ttl',type=float,default=300)
    p.add_argument('--stage2-ttl',type=float,default=900)
    p.add_argument('--episode-cooldown-sec',type=float,default=300)
    args = p.parse_args()
    if min(args.stage1_ttl,args.stage2_ttl) <= 0 or args.episode_cooldown_sec < 0:
        p.error('TTLs must be positive and cooldown nonnegative')
    run(Detector(Config(args.stage1_ttl,args.stage2_ttl,args.episode_cooldown_sec)),args)


if __name__ == '__main__':
    main()
